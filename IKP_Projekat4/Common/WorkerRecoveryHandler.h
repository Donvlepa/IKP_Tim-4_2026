#pragma once

#include "WorkerRegistry.h"
#include "RequestRegistry.h"

// Connects the monitor timeout callback to worker recovery.
// Both registries must outlive the context and monitor.
struct WorkerRecoveryContext
{
    WorkerRegistry& workers;
    RequestRegistry& requests;

    WorkerRecoveryContext(
        WorkerRegistry& workerRegistry,
        RequestRegistry& requestRegistry
    ) noexcept
        : workers(workerRegistry),
        requests(requestRegistry)
    {
    }

    WorkerRecoveryContext(
        const WorkerRecoveryContext&
    ) = delete;

    WorkerRecoveryContext& operator=(
        const WorkerRecoveryContext&
        ) = delete;

    // Revalidates an expired session and recovers its request.
    // Only TWR may close the actual worker socket.
    static int handleTimeout(
        void* parameter,
        const WorkerHeartbeatTimeout& candidate,
        uint64_t nowMs,
        uint32_t timeoutMs,
        bool& expired
    ) noexcept
    {
        expired = false;

        if (parameter == nullptr)
        {
            return WSAEINVAL;
        }

        WorkerRecoveryContext* context =
            static_cast<WorkerRecoveryContext*>(
                parameter
                );

        WorkerFailureResult recovery;

        const int result =
            context->workers.recoverExpiredWorker(
                context->requests,
                candidate,
                nowMs,
                timeoutMs,
                recovery
            );

        expired = recovery.invalidated;

        return result;
    }
};