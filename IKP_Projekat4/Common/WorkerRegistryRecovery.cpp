#include "pch.h"

#include "WorkerRegistry.h"
#include "RequestRegistry.h"

namespace
{
    // Automatically releases the worker registry lock.
    class RegistryLockGuard
    {
    public:
        explicit RegistryLockGuard(
            CRITICAL_SECTION& lock
        ) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~RegistryLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        RegistryLockGuard(
            const RegistryLockGuard&
        ) = delete;

        RegistryLockGuard& operator=(
            const RegistryLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };
}

// Recovers a disconnected worker session.
int WorkerRegistry::recoverDisconnectedWorker(
    RequestRegistry& requests,
    uint64_t workerId,
    uint64_t sessionId,
    WorkerFailureResult& result
) noexcept
{
    return recoverWorkerFailure(
        requests,
        workerId,
        sessionId,
        nullptr,
        0,
        0,
        result
    );
}

// Recovers an expired worker session.
int WorkerRegistry::recoverExpiredWorker(
    RequestRegistry& requests,
    const WorkerHeartbeatTimeout& candidate,
    uint64_t nowMs,
    uint32_t timeoutMs,
    WorkerFailureResult& result
) noexcept
{
    return recoverWorkerFailure(
        requests,
        candidate.workerId,
        candidate.sessionId,
        &candidate,
        nowMs,
        timeoutMs,
        result
    );
}

// Recovers an unfinished request from an invalidated session.
//
// The worker session lock and worker registry lock must
// remain held throughout this operation.
int WorkerRegistry::recoverAssignmentLocked(
    RequestRegistry& requests,
    WorkerFailureResult& result
) noexcept
{
    const int requestError =
        requests.getFatalError();

    if (requestError != 0)
    {
        return requestError;
    }

    if (!requests.isValid())
    {
        return WSAEINVAL;
    }

    const WorkerEntry& previous =
        result.previousState;

    // STEP 1: FREE workers have no unfinished assignment.
    if (previous.status == WorkerStatus::FREE)
    {
        return 0;
    }

    if (previous.status != WorkerStatus::BUSY ||
        previous.currentRequestId == 0 ||
        previous.currentReservationId == 0)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 2: Retrieve the protected assignment metadata.
    RegisteredRequestInfo request;

    if (!requests.getRequest(
        previous.currentRequestId,
        request))
    {
        return ERROR_INVALID_DATA;
    }

    if (request.lbRequestId !=
        previous.currentRequestId)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 3: Handle requests that are already queued.
    //
    // TD may have reserved a worker without starting
    // an assignment, or already rolled back a failed send.
    //
    // Do not insert another queue item or signal.
    if (request.status == RequestStatus::QUEUED)
    {
        return request.assignedWorkerId == 0 &&
            !request.responseSent
            ? 0
            : ERROR_INVALID_DATA;
    }

    // STEP 4: Preserve completed and cancelled requests.
    //
    // TWR may have committed a result immediately
    // before the worker session was invalidated.
    if (request.status == RequestStatus::COMPLETED ||
        request.status == RequestStatus::CANCELLED)
    {
        return 0;
    }

    if (request.status != RequestStatus::IN_PROGRESS)
    {
        return ERROR_INVALID_DATA;
    }

    if (request.assignedWorkerId == 0 ||
        request.attemptId == 0 ||
        request.responseSent)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 5: Never recover another worker's assignment.
    if (request.assignedWorkerId != previous.workerId)
    {
        return 0;
    }

    result.attemptId =
        request.attemptId;

    // STEP 6: Return the unfinished request to the
    // front of its original priority queue.
    //
    // requeueAssignment preserves the original data,
    // user session and attempt identifier.
    const int requeueError =
        requests.requeueAssignment(
            request.lbRequestId,
            previous.workerId,
            request.attemptId
        );

    if (requeueError != 0)
    {
        return requeueError;
    }

    result.requestRequeued =
        true;

    return 0;
}

// Invalidates a worker session and recovers its unfinished request.
int WorkerRegistry::recoverWorkerFailure(
    RequestRegistry& requests,
    uint64_t workerId,
    uint64_t sessionId,
    const WorkerHeartbeatTimeout* candidate,
    uint64_t nowMs,
    uint32_t timeoutMs,
    WorkerFailureResult& result
) noexcept
{
    result =
        WorkerFailureResult{};

    // STEP 1: Validate failure event parameters.
    if (workerId == 0 ||
        sessionId == 0)
    {
        return WSAEINVAL;
    }

    if (candidate != nullptr &&
        (timeoutMs == 0 ||
            timeoutMs == INFINITE))
    {
        return WSAEINVAL;
    }

    // STEP 2: Protect the original worker session.
    //
    // Wait for any active ASSIGN or RESULT lease.
    WorkerRegistryDetail::SessionLockGuard sessionGuard(
        selectSessionLock(workerId)
    );

    // Always acquire the registry lock after the session lock.
    RegistryLockGuard guard(lock_);

    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semFreeWorkers_ == nullptr)
    {
        return WSAEINVAL;
    }

    // STEP 3: Find the original worker session.
    WorkerEntry** found =
        registry_.find(workerId);

    if (found == nullptr ||
        *found == nullptr)
    {
        return 0;
    }

    WorkerEntry& worker =
        **found;

    // Ignore duplicate and outdated failure events.
    if (worker.sessionId != sessionId ||
        worker.status == WorkerStatus::DEAD)
    {
        return 0;
    }

    // STEP 4: Revalidate heartbeat timeout if necessary.
    if (candidate != nullptr)
    {
        if (worker.lastHeartbeatMs !=
            candidate->lastHeartbeatMs ||

            nowMs < worker.lastHeartbeatMs ||

            nowMs - worker.lastHeartbeatMs <
            static_cast<uint64_t>(timeoutMs))
        {
            return 0;
        }
    }

    // STEP 5: Validate worker metadata and counters.
    if (worker.workerId != workerId ||
        worker.workerSocket == INVALID_SOCKET ||
        activeWorkers_ == 0 ||
        freeWorkerCount_ > activeWorkers_)
    {
        fatalError_ =
            ERROR_INVALID_DATA;

        return fatalError_;
    }

    switch (worker.status)
    {
    case WorkerStatus::FREE:

        if (freeWorkerCount_ == 0 ||
            worker.currentRequestId != 0 ||
            worker.currentReservationId != 0)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            return fatalError_;
        }

        break;

    case WorkerStatus::BUSY:

        if (freeWorkerCount_ >= activeWorkers_ ||
            worker.currentRequestId == 0 ||
            worker.currentReservationId == 0)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            return fatalError_;
        }

        break;

    default:

        fatalError_ =
            ERROR_INVALID_DATA;

        return fatalError_;
    }

    // STEP 6: Preserve the original worker state.
    result.previousState =
        worker;

    // STEP 7: Invalidate the failed worker session.
    //
    // A dead worker must not receive further assignments.
    if (worker.status == WorkerStatus::FREE)
    {
        --freeWorkerCount_;
    }

    --activeWorkers_;

    worker.status =
        WorkerStatus::DEAD;

    worker.workerSocket =
        INVALID_SOCKET;

    worker.currentRequestId = 0;

    worker.currentReservationId = 0;

    result.invalidated =
        true;

    // Leave stale free tokens for TD to discard.
    // TWR remains the actual socket owner.

    // STEP 8: Recover the unfinished request before
    // releasing the worker registry and session locks.
    //
    // A new session cannot register with this worker ID
    // until the recovery operation has finished.
    const int recoveryError =
        recoverAssignmentLocked(
            requests,
            result
        );

    if (recoveryError != 0)
    {
        // Preserve the original error and failed worker
        // metadata for controlled system shutdown.
        //
        // Do not silently continue after failed recovery.
        fatalError_ =
            recoveryError;

        return fatalError_;
    }

    return 0;
}