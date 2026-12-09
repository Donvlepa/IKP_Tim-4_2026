#include "pch.h"

#include <process.h>
#include <exception>

#include "WorkerHeartbeatThread.h"
#include "MessageIO.h"

#pragma comment(lib, "Ws2_32.lib")

namespace
{
    // Protects complete TCP message transmission.
    class SendLockGuard
    {
    public:
        explicit SendLockGuard(
            CRITICAL_SECTION& lock
        ) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~SendLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        SendLockGuard(
            const SendLockGuard&
        ) = delete;

        SendLockGuard& operator=(
            const SendLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };
}

// Initializes heartbeat thread resources.
WorkerHeartbeatThread::WorkerHeartbeatThread(
    SOCKET socketHandle,
    CRITICAL_SECTION& sendLock
) noexcept
    : socket_(socketHandle),
    sendLock_(sendLock)
{
    InitializeCriticalSection(
        &statisticsLock_
    );
}

// Stops THB before releasing its resources.
WorkerHeartbeatThread::~WorkerHeartbeatThread()
noexcept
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

// Starts periodic heartbeat transmission.
int WorkerHeartbeatThread::start(
    uint32_t intervalMs,
    uint32_t sendTimeoutMs
) noexcept
{
    // STEP 1: Validate lifecycle state.
    if (started_ ||
        thread_ != nullptr ||
        stopEvent_ != nullptr)
    {
        return WSAEALREADY;
    }

    // STEP 2: Validate the socket and timeouts.
    if (socket_ == INVALID_SOCKET)
    {
        return WSAENOTSOCK;
    }

    if (intervalMs == 0 ||
        intervalMs == INFINITE ||

        sendTimeoutMs == 0 ||
        sendTimeoutMs == INFINITE)
    {
        return WSAEINVAL;
    }

    // STEP 3: Create a manual-reset stop event.
    stopEvent_ =
        CreateEventW(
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

    intervalMs_ =
        intervalMs;

    sendTimeoutMs_ =
        sendTimeoutMs;

    // STEP 4: Initialize heartbeat statistics.
    workingStatistics_ =
        WorkerHeartbeatStatistics{};

    workingStatistics_.running =
        true;

    publishStatistics();

    // STEP 5: Create the heartbeat thread.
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

        stopEvent_ =
            nullptr;

        return WSAENOBUFS;
    }

    thread_ =
        reinterpret_cast<HANDLE>(
            threadHandle
            );

    started_ =
        true;

    return 0;
}

// Signals shutdown and joins THB.
int WorkerHeartbeatThread::stop() noexcept
{
    if (thread_ != nullptr)
    {
        // STEP 1: Interrupt periodic waiting.
        if (!SetEvent(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        // STEP 2: Wait for heartbeat transmission
        // to finish.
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

        thread_ =
            nullptr;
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

        stopEvent_ =
            nullptr;
    }

    const WorkerHeartbeatStatistics statistics =
        getStatistics();

    return statistics.shutdownError != 0
        ? statistics.shutdownError
        : statistics.lastError;
}

// Returns a consistent statistics snapshot.
WorkerHeartbeatStatistics
WorkerHeartbeatThread::getStatistics() noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    const WorkerHeartbeatStatistics statistics =
        publishedStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );

    return statistics;
}

// Publishes thread-owned heartbeat statistics.
void WorkerHeartbeatThread::publishStatistics()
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
unsigned __stdcall WorkerHeartbeatThread::threadEntry(
    void* parameter
)
{
    WorkerHeartbeatThread* heartbeat =
        static_cast<WorkerHeartbeatThread*>(
            parameter
            );

    return heartbeat->run();
}

// Executes periodic heartbeat transmission.
unsigned WorkerHeartbeatThread::run() noexcept
{
    try
    {
        while (true)
        {
            // STEP 1: Wait for the next heartbeat interval.
            // A stop signal interrupts this wait immediately.
            const DWORD waitResult =
                WaitForSingleObject(
                    stopEvent_,
                    intervalMs_
                );

            if (waitResult == WAIT_OBJECT_0)
            {
                break;
            }

            if (waitResult != WAIT_TIMEOUT)
            {
                workingStatistics_.lastError =
                    waitResult == WAIT_FAILED
                    ? static_cast<int>(
                        GetLastError()
                        )
                    : ERROR_INVALID_DATA;

                break;
            }

            // STEP 2: Prepare the heartbeat message.
            HeartbeatPayload heartbeat;

            std::size_t bytesSent = 0;

            int sendError = 0;

            {
                // STEP 3: Protect the complete TCP frame.
                // TP must use the same critical section.
                SendLockGuard guard(sendLock_);

                // Check shutdown again after acquiring
                // the shared send lock.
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

                // STEP 4: Send the complete HEARTBEAT.
                try
                {
                    sendError =
                        MessageIO::sendMessage(
                            socket_,
                            heartbeat,
                            bytesSent,
                            sendTimeoutMs_
                        );
                }
                catch (...)
                {
                    sendError =
                        ERROR_UNHANDLED_EXCEPTION;
                }

                // STEP 5: Invalidate a failed TCP stream.
                // Do not retry a partial message.
                // The socket owner remains responsible
                // for closing the socket.
                if (sendError != 0)
                {
                    if (shutdown(
                        socket_,
                        SD_BOTH
                    ) == SOCKET_ERROR)
                    {
                        const int shutdownError =
                            WSAGetLastError();

                        if (shutdownError != WSAENOTCONN)
                        {
                            workingStatistics_.shutdownError =
                                shutdownError;
                        }
                    }
                }
            }

            // STEP 6: Stop after a transmission failure.
            if (sendError != 0)
            {
                workingStatistics_.lastError =
                    sendError;

                break;
            }

            // STEP 7: Record successful transmission.
            ++workingStatistics_.sentHeartbeats;

            workingStatistics_.totalBytesSent +=
                static_cast<uint64_t>(
                    bytesSent
                    );

            workingStatistics_.lastHeartbeatAtMs =
                GetTickCount64();

            publishStatistics();
        }
    }
    catch (...)
    {
        // Prevent exceptions from escaping the thread.
        workingStatistics_.lastError =
            ERROR_UNHANDLED_EXCEPTION;
    }

    // STEP 8: Publish the final thread state.
    workingStatistics_.running =
        false;

    publishStatistics();

    return workingStatistics_.lastError == 0 &&
        workingStatistics_.shutdownError == 0
        ? 0
        : 1;
}