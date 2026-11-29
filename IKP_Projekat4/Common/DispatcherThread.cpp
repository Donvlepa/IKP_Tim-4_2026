
#include "pch.h"

#include <process.h>
#include <exception>

#include "DispatcherThread.h"

namespace
{
    // Periodically checks registry health while waiting.
    constexpr DWORD AVAILABILITY_WAIT_MS = 100;

    // Prevents rapid retry loops after recoverable failures.
    constexpr DWORD RETRY_WAIT_MS = 10;
}

// Initializes the dispatcher thread and its shared resources.
DispatcherThread::DispatcherThread(
    RequestRegistry& requests,
    WorkerRegistry& workers
) noexcept
    : requests_(requests),
    workers_(workers),
    dispatcher_(requests, workers)
{
    InitializeCriticalSection(
        &statisticsLock_
    );
}

// Stops the dispatcher before releasing its resources.
DispatcherThread::~DispatcherThread() noexcept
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

// Starts the dispatcher thread.
int DispatcherThread::start(
    uint32_t sendTimeoutMs
) noexcept
{
    // STEP 1: Validate lifecycle state and timeout.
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
    const DispatcherStatistics previous =
        getStatistics();

    if (previous.lastError != 0)
    {
        return previous.lastError;
    }

    // STEP 2: Validate both shared registries.
    const int requestError =
        requests_.getFatalError();

    const int workerError =
        workers_.getFatalError();

    if (requestError != 0 ||
        workerError != 0)
    {
        return requestError != 0
            ? requestError
            : workerError;
    }

    if (!requests_.isValid() ||
        !workers_.isValid())
    {
        return WSAEINVAL;
    }

    // STEP 3: Create the manual-reset stop event.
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
    // Preserve the scheduler counters across normal restarts.
    workingStatistics_ =
        DispatcherStatistics{};

    workingStatistics_.running = true;

    workingStatistics_.highCount =
        dispatcher_.getHighCount();

    workingStatistics_.mediumCount =
        dispatcher_.getMediumCount();

    publishStatistics();

    // STEP 5: Create the dispatcher thread.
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
        workingStatistics_.running = false;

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

// Signals shutdown and waits for the dispatcher to finish.
int DispatcherThread::stop() noexcept
{
    // STEP 1: Signal the stop event.
    if (thread_ != nullptr)
    {
        if (!SetEvent(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        // STEP 2: Wait for the current dispatch cycle to finish.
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

    // STEP 5: Return the recorded runtime error.
    return getStatistics().lastError;
}

// Returns a synchronized statistics snapshot.
DispatcherStatistics
DispatcherThread::getStatistics() noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    const DispatcherStatistics result =
        publishedStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );

    return result;
}

// Publishes consistent dispatcher statistics.
void DispatcherThread::publishStatistics()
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
unsigned __stdcall DispatcherThread::threadEntry(
    void* parameter
)
{
    DispatcherThread* dispatcher =
        static_cast<DispatcherThread*>(
            parameter
            );

    return dispatcher->run();
}

// Waits for a stop event or an availability semaphore.
int DispatcherThread::waitForAvailability(
    HANDLE semaphore
) noexcept
{
    if (semaphore == nullptr ||
        stopEvent_ == nullptr)
    {
        return WSAEINVAL;
    }

    HANDLE handles[2] =
    {
        stopEvent_,
        semaphore
    };

    const DWORD waitResult =
        WaitForMultipleObjects(
            2,
            handles,
            FALSE,
            AVAILABILITY_WAIT_MS
        );

    // A stop signal or timeout returns control to the loop.
    if (waitResult == WAIT_OBJECT_0 ||
        waitResult == WAIT_TIMEOUT)
    {
        return 0;
    }

    if (waitResult == WAIT_OBJECT_0 + 1)
    {
        // Waiting on a semaphore consumes one signal.
        // Restore it before dispatchOnce() reserves a resource.
        if (!ReleaseSemaphore(
            semaphore,
            1,
            nullptr))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        return 0;
    }

    if (waitResult == WAIT_FAILED)
    {
        return static_cast<int>(
            GetLastError()
            );
    }

    return ERROR_INVALID_DATA;
}

// Waits briefly before another recoverable dispatch attempt.
int DispatcherThread::waitBeforeRetry()
noexcept
{
    const DWORD waitResult =
        WaitForSingleObject(
            stopEvent_,
            RETRY_WAIT_MS
        );

    if (waitResult == WAIT_OBJECT_0 ||
        waitResult == WAIT_TIMEOUT)
    {
        return 0;
    }

    if (waitResult == WAIT_FAILED)
    {
        return static_cast<int>(
            GetLastError()
            );
    }

    return ERROR_INVALID_DATA;
}

// Runs the dispatcher event loop.
unsigned DispatcherThread::run() noexcept
{
    try
    {
        while (true)
        {
            // STEP 1: Check for a stop request.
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

            // STEP 2: Execute one complete dispatch cycle.
            const DispatchResult result =
                dispatcher_.dispatchOnce(
                    sendTimeoutMs_
                );

            workingStatistics_.lastResult =
                result;

            workingStatistics_.highCount =
                dispatcher_.getHighCount();

            workingStatistics_.mediumCount =
                dispatcher_.getMediumCount();

            // STEP 3: Process the dispatch result.
            int waitError = 0;

            switch (result.status)
            {
            case DispatchStatus::Assigned:
                ++workingStatistics_
                    .successfulAssignments;

                workingStatistics_.totalBytesSent +=
                    static_cast<uint64_t>(
                        result.bytesSent
                        );

                publishStatistics();

                break;

            case DispatchStatus::Idle:
                ++workingStatistics_
                    .idleCycles;

                if (result.lbRequestId == 0)
                {
                    // No request was available.
                    ++workingStatistics_
                        .requestWaits;

                    publishStatistics();

                    waitError =
                        waitForAvailability(
                            requests_
                            .getRequestsSemaphore()
                        );
                }
                else
                {
                    // A request was available, but no
                    // valid free worker could be reserved.
                    ++workingStatistics_
                        .workerWaits;

                    publishStatistics();

                    waitError =
                        waitForAvailability(
                            workers_
                            .getFreeWorkersSemaphore()
                        );
                }

                break;

            case DispatchStatus::Retry:
                ++workingStatistics_
                    .retryCycles;

                publishStatistics();

                waitError =
                    waitBeforeRetry();

                break;

            case DispatchStatus::Fatal:
                // Prioritize cleanup and shutdown failures.
                if (result.cleanupError != 0)
                {
                    workingStatistics_.lastError =
                        result.cleanupError;
                }
                else if (result.shutdownError != 0)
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

            // STEP 4: Handle synchronization failures.
            if (waitError != 0 &&
                workingStatistics_.lastError == 0)
            {
                workingStatistics_.lastError =
                    waitError;
            }

            // STEP 5: Stop dispatching on a fatal error.
            if (workingStatistics_.lastError != 0)
            {
                break;
            }
        }
    }
    catch (...)
    {
        // Do not allow exceptions to escape the thread entry.
        // The owner must initiate controlled shutdown.
        workingStatistics_.lastError =
            ERROR_UNHANDLED_EXCEPTION;
    }

    // STEP 6: Publish the final thread state.
    workingStatistics_.running = false;

    publishStatistics();

    return workingStatistics_.lastError == 0
        ? 0
        : 1;
}
