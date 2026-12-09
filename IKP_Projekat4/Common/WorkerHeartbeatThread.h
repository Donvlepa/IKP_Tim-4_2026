#pragma once

#include <winsock2.h>
#include <Windows.h>
#include <cstdint>

#include "Constants.h"

// Contains synchronized heartbeat thread statistics.
struct WorkerHeartbeatStatistics
{
    bool running = false;

    uint64_t sentHeartbeats = 0;

    uint64_t totalBytesSent = 0;

    uint64_t lastHeartbeatAtMs = 0;

    int shutdownError = 0;

    int lastError = 0;
};

// Owns the worker heartbeat thread.
// The socket, send lock and optional shared send error
// are borrowed and must outlive the thread.
//
// All access to sharedSendError must be protected
// by the same send critical section.
class WorkerHeartbeatThread
{
public:
    WorkerHeartbeatThread(
        SOCKET socketHandle,
        CRITICAL_SECTION& sendLock,
        int* sharedSendError = nullptr
    ) noexcept;

    ~WorkerHeartbeatThread() noexcept;

    WorkerHeartbeatThread(
        const WorkerHeartbeatThread&
    ) = delete;

    WorkerHeartbeatThread& operator=(
        const WorkerHeartbeatThread&
        ) = delete;

    WorkerHeartbeatThread(
        WorkerHeartbeatThread&&
    ) = delete;

    WorkerHeartbeatThread& operator=(
        WorkerHeartbeatThread&&
        ) = delete;

    // Starts periodic heartbeat transmission.
    // Each object supports one successful startup.
    int start(
        uint32_t intervalMs =
        Constants::HEARTBEAT_INTERVAL_MS,
        uint32_t sendTimeoutMs = 2000
    ) noexcept;

    // Signals shutdown and joins THB.
    int stop() noexcept;

    // Returns synchronized heartbeat statistics.
    WorkerHeartbeatStatistics getStatistics()
        noexcept;

private:
    SOCKET socket_;

    CRITICAL_SECTION& sendLock_;

    // Shared terminal transmission error.
    int* sharedSendError_;

    HANDLE stopEvent_ = nullptr;

    HANDLE thread_ = nullptr;

    bool started_ = false;

    uint32_t intervalMs_ =
        Constants::HEARTBEAT_INTERVAL_MS;

    uint32_t sendTimeoutMs_ = 2000;

    WorkerHeartbeatStatistics workingStatistics_;

    WorkerHeartbeatStatistics publishedStatistics_;

    CRITICAL_SECTION statisticsLock_;

    static unsigned __stdcall threadEntry(
        void* parameter
    );

    unsigned run() noexcept;

    void publishStatistics() noexcept;
};