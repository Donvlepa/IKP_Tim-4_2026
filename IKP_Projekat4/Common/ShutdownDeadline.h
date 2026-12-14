#pragma once

#include "ShutdownState.h"
#include "RequestRegistry.h"

// Describes the next action during graceful draining.
enum class DrainDecision
{
    Wait,
    ProcessingComplete,
    TimeoutReached,
    Invalid
};

// Evaluates the processing deadline without blocking.
class ShutdownDeadline
{
public:
    static constexpr uint32_t DEFAULT_DRAIN_TIMEOUT_MS = 10000;

    // Uses monotonic timestamps supplied by the coordinator.
    static DrainDecision evaluate(
        const ShutdownSnapshot& shutdown,
        const RequestDrainSnapshot& requests,
        uint64_t nowMs,
        uint32_t timeoutMs = DEFAULT_DRAIN_TIMEOUT_MS
    ) noexcept
    {
        // STEP 1: Validate the shutdown state and timeout.
        if (shutdown.phase != ShutdownPhase::DRAINING ||
            !requests.valid ||
            timeoutMs == 0 ||
            timeoutMs == INFINITE ||
            nowMs < shutdown.drainStartedAtMs)
        {
            return DrainDecision::Invalid;
        }

        // STEP 2: Preserve already completed processing.
        // Pending responses are drained separately.
        if (requests.isProcessingComplete())
        {
            return DrainDecision::ProcessingComplete;
        }

        // STEP 3: Evaluate the elapsed processing time.
        const uint64_t elapsedMs =
            nowMs - shutdown.drainStartedAtMs;

        if (elapsedMs >= static_cast<uint64_t>(timeoutMs))
        {
            return DrainDecision::TimeoutReached;
        }

        return DrainDecision::Wait;
    }

private:
    ShutdownDeadline() = delete;
};