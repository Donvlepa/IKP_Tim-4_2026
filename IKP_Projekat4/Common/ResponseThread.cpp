#include "pch.h"

#include <process.h>
#include <exception>

#include "ResponseThread.h"

namespace
{
    // Limits the response wait duration so that TO
    // periodically checks its stop event.
    constexpr DWORD RESPONSE_WAIT_MS = 50;
}

// Initializes the output thread.
ResponseThread::ResponseThread(
    RequestRegistry& requests
) noexcept
    : requests_(requests)
{
    InitializeCriticalSection(
        &statisticsLock_
    );
}

// Stops TO before releasing synchronization resources.
ResponseThread::~ResponseThread() noexcept
{
    stop();

    if (thread_ != nullptr ||
        stopEvent_ != nullptr)
    {
        std::terminate();
    }

    DeleteCriticalSection(
        &statisticsLock_
    );
}

// Starts the output thread.
int ResponseThread::start(
    uint32_t sendTimeoutMs
) noexcept
{
    // STEP 1: Validate lifecycle and timeout.
    if (thread_ != nullptr ||
        stopEvent_ != nullptr)
    {
        return WSAEALREADY;
    }

    if (sendTimeoutMs == 0 ||
        sendTimeoutMs == INFINITE)
    {
        return WSAEINVAL;
    }

    // Do not restart after a fatal runtime failure.
    const ResponseThreadStatistics previous =
        getStatistics();

    if (previous.lastError != 0)
    {
        return previous.lastError;
    }

    // STEP 2: Validate the shared request registry.
    const int registryError =
        requests_.getFatalError();

    if (registryError != 0)
    {
        return registryError;
    }

    if (!requests_.isValid() ||
        requests_.getResponsesSemaphore() == nullptr)
    {
        return WSAEINVAL;
    }

    // STEP 3: Create a manual-reset stop event.
    stopEvent_ = CreateEventW(
        nullptr,
        TRUE,
        FALSE,
        nullptr
    );

    if (stopEvent_ == nullptr)
    {
        return static_cast<int>(
            GetLastError()
            );
    }

    sendTimeoutMs_ =
        sendTimeoutMs;

    // STEP 4: Initialize statistics for this run.
    workingStatistics_ =
        ResponseThreadStatistics{};

    workingStatistics_.running =
        true;

    publishStatistics();

    // STEP 5: Create the output thread.
    const uintptr_t threadHandle =
        _beginthreadex(
            nullptr,
            0,
            threadEntry,
            this,
            0,
            nullptr
        );

    if (threadHandle == 0)
    {
        workingStatistics_.running =
            false;

        publishStatistics();

        if (!CloseHandle(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        stopEvent_ = nullptr;

        return WSAENOBUFS;
    }

    thread_ =
        reinterpret_cast<HANDLE>(
            threadHandle
            );

    return 0;
}

// Signals shutdown and waits for TO completion.
int ResponseThread::stop() noexcept
{
    if (thread_ != nullptr)
    {
        // STEP 1: Signal the stop event.
        if (!SetEvent(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        // STEP 2: Wait for the current delivery to finish.
        const DWORD waitResult =
            WaitForSingleObject(
                thread_,
                INFINITE
            );

        if (waitResult != WAIT_OBJECT_0)
        {
            return waitResult == WAIT_FAILED
                ? static_cast<int>(
                    GetLastError()
                    )
                : ERROR_INVALID_DATA;
        }

        // STEP 3: Release the thread handle.
        if (!CloseHandle(thread_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        thread_ = nullptr;
    }

    // STEP 4: Release the stop event.
    if (stopEvent_ != nullptr)
    {
        if (!CloseHandle(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        stopEvent_ = nullptr;
    }

    return getStatistics().lastError;
}

// Returns synchronized output statistics.
ResponseThreadStatistics
ResponseThread::getStatistics() noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    const ResponseThreadStatistics statistics =
        publishedStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );

    return statistics;
}

// Publishes thread-owned statistics.
void ResponseThread::publishStatistics()
noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    publishedStatistics_ =
        workingStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );
}

// Windows thread entry point.
unsigned __stdcall ResponseThread::threadEntry(
    void* parameter
)
{
    ResponseThread* output =
        static_cast<ResponseThread*>(
            parameter
            );

    return output->run();
}

// Executes the output thread loop.
unsigned ResponseThread::run() noexcept
{
    try
    {
        while (true)
        {
            // STEP 1: Check the stop event.
            const DWORD stopResult =
                WaitForSingleObject(
                    stopEvent_,
                    0
                );

            if (stopResult == WAIT_OBJECT_0)
            {
                break;
            }

            if (stopResult != WAIT_TIMEOUT)
            {
                workingStatistics_.lastError =
                    stopResult == WAIT_FAILED
                    ? static_cast<int>(
                        GetLastError()
                        )
                    : ERROR_INVALID_DATA;

                break;
            }

            // STEP 2: Wait for and deliver one response.
            //
            // deliverNextResponse() consumes exactly
            // one response semaphore signal.
            //
            // The request registry protects socket access.
            const ResponseDeliveryResult result =
                requests_.deliverNextResponse(
                    RESPONSE_WAIT_MS,
                    sendTimeoutMs_
                );

            // STEP 3: Process the delivery outcome.
            switch (result.status)
            {
            case ResponseDeliveryStatus::Idle:

                ++workingStatistics_.idleCycles;

                break;

            case ResponseDeliveryStatus::Sent:

                workingStatistics_.lastResult =
                    result;

                ++workingStatistics_.sentResponses;

                workingStatistics_.totalBytesSent +=
                    static_cast<uint64_t>(
                        result.bytesSent
                        );

                break;

            case ResponseDeliveryStatus::SkippedDisconnected:

                workingStatistics_.lastResult =
                    result;

                ++workingStatistics_.skippedResponses;

                break;

            case ResponseDeliveryStatus::TransportFailed:

                workingStatistics_.lastResult =
                    result;

                ++workingStatistics_.failedResponses;

                workingStatistics_.lastTransportError =
                    result.error;

                // Continue serving unrelated user sessions.
                // The failed response must never be retried.

                break;

            case ResponseDeliveryStatus::Fatal:

                workingStatistics_.lastResult =
                    result;

                // Prioritize failure to invalidate
                // the affected TCP connection.
                if (result.shutdownError != 0 &&
                    result.shutdownError != WSAENOTCONN)
                {
                    workingStatistics_.lastError =
                        result.shutdownError;
                }
                else
                {
                    workingStatistics_.lastError =
                        result.error != 0
                        ? result.error
                        : ERROR_INVALID_DATA;
                }

                break;

            default:

                workingStatistics_.lastError =
                    ERROR_INVALID_DATA;

                break;
            }

            // STEP 4: Check registry health.
            if (workingStatistics_.lastError == 0)
            {
                workingStatistics_.lastError =
                    requests_.getFatalError();
            }

            publishStatistics();

            // STEP 5: Stop on internal failures.
            if (workingStatistics_.lastError != 0)
            {
                break;
            }
        }
    }
    catch (...)
    {
        // Prevent exceptions from escaping the thread.
        workingStatistics_.lastError =
            ERROR_UNHANDLED_EXCEPTION;
    }

    // STEP 6: Publish the final thread state.
    workingStatistics_.running =
        false;

    publishStatistics();

    return workingStatistics_.lastError == 0
        ? 0
        : 1;
}