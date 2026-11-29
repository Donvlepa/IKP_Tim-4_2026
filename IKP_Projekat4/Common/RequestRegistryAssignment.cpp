
#include "pch.h"

#include "RequestRegistry.h"

namespace
{
    // Automatically releases the registry critical section.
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

// Starts a new request assignment attempt.
int RequestRegistry::startAssignment(
    uint64_t lbRequestId,
    uint64_t workerId,
    RequestAssignment& assignment
) noexcept
{
    RegistryLockGuard guard(lock_);

    // STEP 1: Validate registry health and parameters.
    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semRequests_ == nullptr)
    {
        return WSAEINVAL;
    }

    if (lbRequestId == 0 ||
        workerId == 0 ||
        reservedRequestId_ != lbRequestId)
    {
        return WSAEINVAL;
    }

    // STEP 2: Find the reserved request.
    StoredRequest** found =
        registry_.find(lbRequestId);

    if (found == nullptr ||
        *found == nullptr)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    RequestEntry& entry =
        (*found)->entry;

    // STEP 3: Validate request metadata.
    if (entry.lbRequestId != lbRequestId ||
        entry.status != RequestStatus::QUEUED ||
        entry.assignedWorkerId != 0 ||
        entry.responseSent)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    // Prevent attempt identifier overflow.
    if (entry.attemptId == UINT64_MAX)
    {
        fatalError_ = ERROR_ARITHMETIC_OVERFLOW;

        return fatalError_;
    }

    // STEP 4: Validate the selected queue head.
    Queue<uint64_t>* queue =
        selectQueue(entry.priority);

    uint64_t queuedId = 0;

    if (queue == nullptr ||
        !queue->peek(queuedId))
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    // A requeued request may have been inserted ahead
    // of the reserved request.
    // The dispatcher must cancel and retry selection.
    if (queuedId != lbRequestId)
    {
        return WSAEWOULDBLOCK;
    }

    // STEP 5: Remove the reserved request.
    if (!queue->dequeue(queuedId) ||
        queuedId != lbRequestId)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    // The semaphore signal was already consumed
    // by reserveNext().

    // STEP 6: Start the new assignment attempt.
    ++entry.attemptId;

    entry.status =
        RequestStatus::IN_PROGRESS;

    entry.assignedWorkerId =
        workerId;

    reservedRequestId_ = 0;

    // STEP 7: Return assignment metadata.
    assignment.lbRequestId =
        entry.lbRequestId;

    assignment.attemptId =
        entry.attemptId;

    assignment.workerId =
        workerId;

    assignment.priority =
        entry.priority;

    assignment.queuesAfter =
    {
        !qh_.isEmpty(),
        !qm_.isEmpty(),
        !ql_.isEmpty()
    };

    return 0;
}

// Returns a matching assignment to its priority queue.
int RequestRegistry::requeueAssignment(
    uint64_t lbRequestId,
    uint64_t workerId,
    uint64_t attemptId
) noexcept
{
    RegistryLockGuard guard(lock_);

    // STEP 1: Validate registry health and parameters.
    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semRequests_ == nullptr ||
        lbRequestId == 0 ||
        workerId == 0 ||
        attemptId == 0)
    {
        return WSAEINVAL;
    }

    // STEP 2: Find the assigned request.
    StoredRequest** found =
        registry_.find(lbRequestId);

    if (found == nullptr ||
        *found == nullptr)
    {
        return WSAEINVAL;
    }

    RequestEntry& entry =
        (*found)->entry;

    // STEP 3: Reject stale or duplicate requeue operations.
    if (entry.lbRequestId != lbRequestId ||
        entry.status != RequestStatus::IN_PROGRESS ||
        entry.assignedWorkerId != workerId ||
        entry.attemptId != attemptId ||
        entry.responseSent)
    {
        return WSAEINVAL;
    }

    // STEP 4: Select the original priority queue.
    Queue<uint64_t>* queue =
        selectQueue(entry.priority);

    if (queue == nullptr)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    // STEP 5: Insert the request at the front of its queue.
    // Preserve the active assignment if allocation fails.
    if (!queue->enqueueFront(lbRequestId))
    {
        return WSAENOBUFS;
    }

    // STEP 6: Restore queued metadata.
    entry.status =
        RequestStatus::QUEUED;

    entry.assignedWorkerId = 0;

    // Preserve attemptId for stale result protection.

    // STEP 7: Restore one request semaphore signal.
    // A synchronization failure leaves the request queued
    // and marks the registry as unhealthy.
    return restoreRequestSignalLocked();
}
