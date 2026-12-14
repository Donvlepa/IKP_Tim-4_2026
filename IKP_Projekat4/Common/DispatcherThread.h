
#pragma once

#include <winsock2.h>
#include <Windows.h>

#include <cstdint>

#include "Dispatcher.h"

// Contains synchronized dispatcher thread statistics.
struct DispatcherStatistics
{
    bool running = false;

    uint64_t successfulAssignments = 0;

    uint64_t idleCycles = 0;

    uint64_t retryCycles = 0;

    uint64_t requestWaits = 0;

    uint64_t workerWaits = 0;

    uint64_t totalBytesSent = 0;

    uint32_t highCount = 0;

    uint32_t mediumCount = 0;

    int lastError = 0;

    DispatchResult lastResult;
};

// Owns and manages the dispatcher thread.
// Lifecycle operations must be serialized by the owner.
// Both registries must outlive this object.
class DispatcherThread
{
public:
    DispatcherThread(
        RequestRegistry& requests,
        WorkerRegistry& workers
    ) noexcept;

    ~DispatcherThread() noexcept;

    DispatcherThread(
        const DispatcherThread&
    ) = delete;

    DispatcherThread& operator=(
        const DispatcherThread&
        ) = delete;

    DispatcherThread(
        DispatcherThread&&
    ) = delete;

    DispatcherThread& operator=(
        DispatcherThread&&
        ) = delete;

    // Starts the dispatcher thread.
    // A normal stop allows restart with preserved scheduler state.
    // A fatal runtime error prevents restart.
    int start(
        uint32_t sendTimeoutMs = 2000
    ) noexcept;

    // Signals the stop event and joins the dispatcher thread.
    // Returns zero on success or the recorded error.
    int stop() noexcept;

    // Returns a synchronized statistics snapshot.
    DispatcherStatistics getStatistics() noexcept;

private:
    RequestRegistry& requests_;

    WorkerRegistry& workers_;

    Dispatcher dispatcher_;

    HANDLE stopEvent_ = nullptr;

    HANDLE thread_ = nullptr;

    uint32_t sendTimeoutMs_ = 2000;

    DispatcherStatistics workingStatistics_;

    DispatcherStatistics publishedStatistics_;

    CRITICAL_SECTION statisticsLock_;

    // Windows thread entry point.
    static unsigned __stdcall threadEntry(
        void* parameter
    );

    // Executes the dispatcher event loop.
    unsigned run() noexcept;

    // Waits for a stop event or an availability signal.
    // Any consumed semaphore signal is restored.
    int waitForAvailability(
        HANDLE semaphore
    ) noexcept;

    // Waits briefly before retrying a failed assignment.
    int waitBeforeRetry() noexcept;

    // Publishes a consistent statistics snapshot.
    void publishStatistics() noexcept;
};
