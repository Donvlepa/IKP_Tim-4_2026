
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

// Restores one consumed request semaphore signal.
int RequestRegistry::restoreRequestSignalLocked()
noexcept
{
    if (!ReleaseSemaphore(
        semRequests_,
        1,
        nullptr))
    {
        if (fatalError_ == 0)
        {
            fatalError_ =
                static_cast<int>(GetLastError());
        }

        return fatalError_;
    }

    return 0;
}

// Selects and reserves the next request.
int RequestRegistry::reserveNext(
    const PriorityScheduler& scheduler,
    RequestReservation& reservation,
    DWORD timeoutMs
) noexcept
{
    // STEP 1: Check registry health before waiting.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            return fatalError_;
        }

        if (!registry_.isValid() ||
            semRequests_ == nullptr)
        {
            return WSAEINVAL;
        }

        if (reservedRequestId_ != 0)
        {
            return WSAEALREADY;
        }
    }

    // STEP 2: Wait without holding the registry lock.
    const DWORD waitResult =
        WaitForSingleObject(
            semRequests_,
            timeoutMs
        );

    if (waitResult == WAIT_TIMEOUT)
    {
        return WSAEWOULDBLOCK;
    }

    if (waitResult == WAIT_FAILED)
    {
        return static_cast<int>(GetLastError());
    }

    if (waitResult != WAIT_OBJECT_0)
    {
        return ERROR_INVALID_DATA;
    }

    // One request semaphore signal has been consumed.

    // STEP 3: Protect selection and reservation.
    RegistryLockGuard guard(lock_);

    if (fatalError_ != 0)
    {
        restoreRequestSignalLocked();

        return fatalError_;
    }

    if (reservedRequestId_ != 0)
    {
        const int result =
            restoreRequestSignalLocked();

        return result != 0
            ? result
            : WSAEALREADY;
    }

    // STEP 4: Capture all queue states atomically.
    const PriorityQueueState queues
    {
        !qh_.isEmpty(),
        !qm_.isEmpty(),
        !ql_.isEmpty()
    };

    Priority selected = Priority::LOW;

    // STEP 5: Select the next priority.
    if (!scheduler.selectPriority(
        queues, selected))
    {
        // A semaphore signal without a queued request
        // indicates an internal inconsistency.
        fatalError_ = ERROR_INVALID_DATA;

        restoreRequestSignalLocked();

        return fatalError_;
    }

    Queue<uint64_t>* queue =
        selectQueue(selected);

    uint64_t requestId = 0;

    // STEP 6: Inspect the selected queue head.
    if (queue == nullptr ||
        !queue->peek(requestId))
    {
        fatalError_ = ERROR_INVALID_DATA;

        restoreRequestSignalLocked();

        return fatalError_;
    }

    // STEP 7: Validate the corresponding registry entry.
    StoredRequest** found =
        registry_.find(requestId);

    if (found == nullptr ||
        *found == nullptr)
    {
        fatalError_ = ERROR_INVALID_DATA;

        restoreRequestSignalLocked();

        return fatalError_;
    }

    const RequestEntry& entry =
        (*found)->entry;

    if (entry.lbRequestId != requestId ||
        entry.priority != selected ||
        entry.status != RequestStatus::QUEUED ||
        entry.assignedWorkerId != 0)
    {
        fatalError_ = ERROR_INVALID_DATA;

        restoreRequestSignalLocked();

        return fatalError_;
    }

    // STEP 8: Reserve the request without removing it.
    reservedRequestId_ = requestId;

    reservation.lbRequestId = requestId;
    reservation.priority = selected;
    reservation.queuesBefore = queues;

    return 0;
}

// Cancels a request reservation.
int RequestRegistry::cancelReservation(
    uint64_t lbRequestId
) noexcept
{
    RegistryLockGuard guard(lock_);

    if (lbRequestId == 0 ||
        reservedRequestId_ != lbRequestId)
    {
        return WSAEINVAL;
    }

    // Restore the consumed signal before clearing the reservation.
    const int result =
        restoreRequestSignalLocked();

    if (result != 0)
    {
        return result;
    }

    reservedRequestId_ = 0;

    return 0;
}
