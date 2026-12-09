#pragma once

#include <winsock2.h>
#include <Windows.h>

#include <cstdint>
#include <cstddef>

#include "Constants.h"
#include "WorkerRegistry.h"

// Processes a timeout candidate.
//
// The handler must revalidate the worker session.
// If the worker expires, the handler is responsible
// for preserving and recovering its unfinished request.
//
// Returns zero on success or an error code.
using WorkerTimeoutHandler = int (*)(
    void* context,
    const WorkerHeartbeatTimeout& candidate,
    uint64_t nowMs,
    uint32_t timeoutMs,
    bool& expired
    );

// Contains synchronized monitor thread statistics.
struct WorkerMonitorStatistics
{
    bool running = false;

    uint64_t scanCycles = 0;

    uint64_t detectedCandidates = 0;

    uint64_t expiredWorkers = 0;

    uint64_t skippedCandidates = 0;

    uint64_t lastExpiredWorkerId = 0;

    uint64_t lastExpiredSessionId = 0;

    int lastError = 0;
};

// Owns the Load Balancer monitor thread.
//
// The registry and handler context must outlive TM.
// Only one monitor should process timeout candidates.
class WorkerMonitorThread
{
public:
    static constexpr uint32_t
        DEFAULT_SCAN_INTERVAL_MS = 100;

    WorkerMonitorThread(
        WorkerRegistry& workers,
        WorkerTimeoutHandler handler,
        void* context
    ) noexcept;

    ~WorkerMonitorThread() noexcept;

    WorkerMonitorThread(
        const WorkerMonitorThread&
    ) = delete;

    WorkerMonitorThread& operator=(
        const WorkerMonitorThread&
        ) = delete;

    WorkerMonitorThread(
        WorkerMonitorThread&&
    ) = delete;

    WorkerMonitorThread& operator=(
        WorkerMonitorThread&&
        ) = delete;

    // Starts periodic worker monitoring.
    int start(
        uint32_t scanIntervalMs =
        DEFAULT_SCAN_INTERVAL_MS,

        uint32_t heartbeatTimeoutMs =
        Constants::HEARTBEAT_TIMEOUT_MS
    ) noexcept;

    // Signals shutdown and joins the monitor thread.
    int stop() noexcept;

    // Returns a synchronized statistics snapshot.
    WorkerMonitorStatistics getStatistics()
        noexcept;

private:
    WorkerRegistry& workers_;

    WorkerTimeoutHandler handler_;

    void* context_;

    HANDLE stopEvent_ = nullptr;

    HANDLE thread_ = nullptr;

    uint32_t scanIntervalMs_ =
        DEFAULT_SCAN_INTERVAL_MS;

    uint32_t heartbeatTimeoutMs_ =
        Constants::HEARTBEAT_TIMEOUT_MS;

    // Caller-independent storage for timeout candidates.
    WorkerHeartbeatTimeout* candidates_ = nullptr;

    WorkerMonitorStatistics workingStatistics_;

    WorkerMonitorStatistics publishedStatistics_;

    CRITICAL_SECTION statisticsLock_;

    static unsigned __stdcall threadEntry(
        void* parameter
    );

    unsigned run() noexcept;

    // Performs one complete monitoring cycle.
    int scanOnce() noexcept;

    void publishStatistics() noexcept;
};