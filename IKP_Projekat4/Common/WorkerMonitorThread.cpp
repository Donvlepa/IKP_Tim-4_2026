#include "pch.h"

#include <process.h>
#include <exception>
#include <new>

#include "WorkerMonitorThread.h"

// Initializes the monitor thread.
WorkerMonitorThread::WorkerMonitorThread(
    WorkerRegistry& workers,
    WorkerTimeoutHandler handler,
    void* context
) noexcept
    : workers_(workers),
    handler_(handler),
    context_(context)
{
    InitializeCriticalSection(
        &statisticsLock_
    );
}

// Stops TM before releasing its resources.
WorkerMonitorThread::~WorkerMonitorThread()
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

// Starts periodic worker monitoring.
int WorkerMonitorThread::start(
    uint32_t scanIntervalMs,
    uint32_t heartbeatTimeoutMs
) noexcept
{
    // STEP 1: Validate lifecycle and configuration.
    if (thread_ != nullptr ||
        stopEvent_ != nullptr ||
        candidates_ != nullptr)
    {
        return WSAEALREADY;
    }

    if (handler_ == nullptr ||

        scanIntervalMs == 0 ||
        scanIntervalMs == INFINITE ||

        heartbeatTimeoutMs == 0 ||
        heartbeatTimeoutMs == INFINITE ||

        scanIntervalMs > heartbeatTimeoutMs)
    {
        return WSAEINVAL;
    }

    // Do not restart after a fatal runtime failure.
    const WorkerMonitorStatistics previous =
        getStatistics();

    if (previous.lastError != 0)
    {
        return previous.lastError;
    }

    // STEP 2: Validate the shared worker registry.
    const int registryError =
        workers_.getFatalError();

    if (registryError != 0)
    {
        return registryError;
    }

    if (!workers_.isValid())
    {
        return WSAEINVAL;
    }

    // STEP 3: Allocate timeout candidate storage.
    //
    // Allocate once instead of allocating memory
    // during every monitoring cycle.
    candidates_ =
        new (std::nothrow) WorkerHeartbeatTimeout[
            WorkerRegistry::MAX_WORKER_RECORDS
        ];

    if (candidates_ == nullptr)
    {
        return WSAENOBUFS;
    }

    // STEP 4: Create the manual-reset stop event.
    stopEvent_ = CreateEventW(
        nullptr,
        TRUE,
        FALSE,
        nullptr
    );

    if (stopEvent_ == nullptr)
    {
        const int error =
            static_cast<int>(
                GetLastError()
                );

        delete[] candidates_;

        candidates_ = nullptr;

        return error;
    }

    scanIntervalMs_ =
        scanIntervalMs;

    heartbeatTimeoutMs_ =
        heartbeatTimeoutMs;

    // STEP 5: Initialize statistics.
    workingStatistics_ =
        WorkerMonitorStatistics{};

    workingStatistics_.running =
        true;

    publishStatistics();

    // STEP 6: Create the monitor thread.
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

        delete[] candidates_;

        candidates_ = nullptr;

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

// Signals shutdown and joins the monitor thread.
int WorkerMonitorThread::stop() noexcept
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

        // STEP 2: Wait for the active scan or
        // timeout handler to finish.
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

    // STEP 4: Release candidate storage only
    // after the monitor thread has terminated.
    delete[] candidates_;

    candidates_ = nullptr;

    // STEP 5: Release the stop event.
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

// Returns a consistent statistics snapshot.
WorkerMonitorStatistics
WorkerMonitorThread::getStatistics() noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    const WorkerMonitorStatistics statistics =
        publishedStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );

    return statistics;
}

// Publishes monitor-owned statistics.
void WorkerMonitorThread::publishStatistics()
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
unsigned __stdcall WorkerMonitorThread::threadEntry(
    void* parameter
)
{
    WorkerMonitorThread* monitor =
        static_cast<WorkerMonitorThread*>(
            parameter
            );

    return monitor->run();
}

// Performs one monitoring cycle.
int WorkerMonitorThread::scanOnce() noexcept
{
    // STEP 1: Sample the monotonic system clock.
    const uint64_t nowMs =
        GetTickCount64();

    std::size_t count = 0;

    // STEP 2: Collect potentially expired worker sessions.
    const int collectError =
        workers_.collectExpiredWorkers(
            nowMs,
            heartbeatTimeoutMs_,
            candidates_,
            WorkerRegistry::MAX_WORKER_RECORDS,
            count
        );

    if (collectError != 0)
    {
        return collectError;
    }

    ++workingStatistics_.scanCycles;

    workingStatistics_.detectedCandidates +=
        static_cast<uint64_t>(
            count
            );

    // STEP 3: Process each timeout candidate.
    for (std::size_t i = 0;
        i < count;
        ++i)
    {
        // Do not start another recovery operation
        // after shutdown has been requested.
        const DWORD stopResult =
            WaitForSingleObject(
                stopEvent_,
                0
            );

        if (stopResult == WAIT_OBJECT_0)
        {
            return 0;
        }

        if (stopResult != WAIT_TIMEOUT)
        {
            return stopResult == WAIT_FAILED
                ? static_cast<int>(
                    GetLastError()
                    )
                : ERROR_INVALID_DATA;
        }

        const WorkerHeartbeatTimeout& candidate =
            candidates_[i];

        bool expired = false;

        // STEP 4: Delegate session revalidation
        // and failure recovery to the handler.
        //
        // No monitor or registry lock is held here.
        const int result =
            handler_(
                context_,
                candidate,
                GetTickCount64(),
                heartbeatTimeoutMs_,
                expired
            );

        if (result != 0)
        {
            return result;
        }

        // STEP 5: Record the outcome.
        if (expired)
        {
            ++workingStatistics_.expiredWorkers;

            workingStatistics_.lastExpiredWorkerId =
                candidate.workerId;

            workingStatistics_.lastExpiredSessionId =
                candidate.sessionId;
        }
        else
        {
            ++workingStatistics_.skippedCandidates;
        }

        const int registryError =
            workers_.getFatalError();

        if (registryError != 0)
        {
            return registryError;
        }

        publishStatistics();
    }

    return workers_.getFatalError();
}

// Executes periodic worker monitoring.
unsigned WorkerMonitorThread::run() noexcept
{
    try
    {
        while (true)
        {
            // STEP 1: Wait without busy polling.
            const DWORD waitResult =
                WaitForSingleObject(
                    stopEvent_,
                    scanIntervalMs_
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

            // STEP 2: Scan the worker registry.
            const int result =
                scanOnce();

            if (result != 0)
            {
                workingStatistics_.lastError =
                    result;

                break;
            }

            // STEP 3: Publish current statistics.
            publishStatistics();
        }
    }
    catch (...)
    {
        workingStatistics_.lastError =
            ERROR_UNHANDLED_EXCEPTION;
    }

    // STEP 4: Publish the terminal thread state.
    workingStatistics_.running =
        false;

    publishStatistics();

    return workingStatistics_.lastError == 0
        ? 0
        : 1;
}