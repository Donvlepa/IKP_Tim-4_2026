
#pragma once

#include <winsock2.h>
#include <cstdint>
#include <cstddef>

#include "RequestRegistry.h"
#include "WorkerRegistry.h"
#include "PriorityScheduler.h"
#include "AssignmentSender.h"

// Represents the outcome of one dispatcher cycle.
enum class DispatchStatus
{
    Idle,
    Assigned,
    Retry,
    Fatal
};

// Contains the result of one dispatch operation.
struct DispatchResult
{
    DispatchStatus status = DispatchStatus::Idle;

    int error = 0;

    int cleanupError = 0;

    int shutdownError = 0;

    uint64_t lbRequestId = 0;

    uint64_t workerId = 0;

    uint64_t sessionId = 0;

    uint64_t attemptId = 0;

    Priority priority = Priority::LOW;

    std::size_t bytesSent = 0;
};

// Coordinates request scheduling and worker assignment.
// Must be used by a single dispatcher thread.
// Both registries must outlive this object.
class Dispatcher
{
public:
    Dispatcher(
        RequestRegistry& requests,
        WorkerRegistry& workers
    ) noexcept;

    Dispatcher(const Dispatcher&) = delete;

    Dispatcher& operator=(
        const Dispatcher&
        ) = delete;

    Dispatcher(Dispatcher&&) = delete;

    Dispatcher& operator=(
        Dispatcher&&
        ) = delete;

    // Executes one complete dispatch cycle.
    // Availability checks are non-blocking.
    // Network delivery uses the specified send timeout.
    // The caller must stop dispatching after a Fatal result.
    DispatchResult dispatchOnce(
        uint32_t sendTimeoutMs = 2000
    );

    // Returns scheduler counters.
    // Must be called by the dispatcher owner thread.
    uint32_t getHighCount() const noexcept;

    uint32_t getMediumCount() const noexcept;

private:
    RequestRegistry& requests_;

    WorkerRegistry& workers_;

    PriorityScheduler scheduler_;

    // Checks whether a worker session is no longer active.
    bool isSessionGone(
        const WorkerReservation& reservation
    ) noexcept;

    // Releases a worker or accepts an already invalidated session.
    int releaseWorker(
        const WorkerReservation& reservation
    ) noexcept;

    // Rolls back reservations before an assignment starts.
    // No send lease may be held when this method is called.
    DispatchResult cancelPending(
        const RequestReservation& request,
        const WorkerReservation* worker,
        DispatchResult result
    ) noexcept;
};
