#include "pch.h"

#include "WorkerRegistry.h"

namespace
{
    // Automatically releases the registry critical section.
    class WorkerRegistryLockGuard
    {
    public:
        explicit WorkerRegistryLockGuard(
            CRITICAL_SECTION& lock
        ) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~WorkerRegistryLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        WorkerRegistryLockGuard(
            const WorkerRegistryLockGuard&
        ) = delete;

        WorkerRegistryLockGuard& operator=(
            const WorkerRegistryLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };

    // Validates the heartbeat timeout configuration.
    bool isValidTimeout(
        uint32_t timeoutMs
    ) noexcept
    {
        return timeoutMs != 0 &&
            timeoutMs != INFINITE;
    }

    // Checks expiration without unsigned subtraction underflow.
    bool hasHeartbeatExpired(
        const WorkerEntry& worker,
        uint64_t nowMs,
        uint32_t timeoutMs
    ) noexcept
    {
        // Only active worker sessions can expire.
        if (worker.status != WorkerStatus::FREE &&
            worker.status != WorkerStatus::BUSY)
        {
            return false;
        }

        // A heartbeat may have been updated after
        // the caller sampled the current time.
        if (nowMs < worker.lastHeartbeatMs)
        {
            return false;
        }

        return
            nowMs - worker.lastHeartbeatMs >=
            static_cast<uint64_t>(timeoutMs);
    }
}

// Collects a synchronized snapshot of expired worker sessions.
int WorkerRegistry::collectExpiredWorkers(
    uint64_t nowMs,
    uint32_t timeoutMs,
    WorkerHeartbeatTimeout* candidates,
    std::size_t capacity,
    std::size_t& count
) noexcept
{
    count = 0;

    // STEP 1: Validate input parameters.
    if (!isValidTimeout(timeoutMs) ||

        (capacity > 0 &&
            candidates == nullptr))
    {
        return WSAEINVAL;
    }

    WorkerRegistryLockGuard guard(lock_);

    // STEP 2: Validate registry health.
    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semFreeWorkers_ == nullptr)
    {
        return WSAEINVAL;
    }

    // STEP 3: Count all expired active sessions.
    // Do not modify the caller's output array yet.
    registry_.forEach(
        [&](uint64_t, WorkerEntry*& worker)
        {
            if (worker != nullptr &&

                hasHeartbeatExpired(
                    *worker,
                    nowMs,
                    timeoutMs))
            {
                ++count;
            }
        }
    );

    // STEP 4: Verify output capacity.
    if (count > capacity)
    {
        return WSAENOBUFS;
    }

    // STEP 5: Copy expired session identities.
    // Both traversals use the same registry lock,
    // so worker state cannot change between them.
    std::size_t index = 0;

    registry_.forEach(
        [&](uint64_t, WorkerEntry*& worker)
        {
            if (worker == nullptr ||

                !hasHeartbeatExpired(
                    *worker,
                    nowMs,
                    timeoutMs))
            {
                return;
            }

            WorkerHeartbeatTimeout& candidate =
                candidates[index];

            candidate.workerId =
                worker->workerId;

            candidate.sessionId =
                worker->sessionId;

            candidate.lastHeartbeatMs =
                worker->lastHeartbeatMs;

            ++index;
        }
    );

    // No worker records or queue signals were modified.
    return 0;
}

// Expires a worker only after synchronized revalidation.
int WorkerRegistry::expireWorker(
    const WorkerHeartbeatTimeout& candidate,
    uint64_t nowMs,
    uint32_t timeoutMs,
    WorkerEntry& previousState,
    bool& expired
) noexcept
{
    expired = false;

    // STEP 1: Validate candidate identity and timeout.
    if (candidate.workerId == 0 ||
        candidate.sessionId == 0 ||
        !isValidTimeout(timeoutMs))
    {
        return WSAEINVAL;
    }

    // STEP 2: Wait for protected socket access to finish.
    //
    // Always acquire the session lock before the registry lock.
    // Never wait for a session lock while holding the registry.
    WorkerRegistryDetail::SessionLockGuard sessionGuard(
        selectSessionLock(
            candidate.workerId
        )
    );

    WorkerRegistryLockGuard guard(lock_);

    // STEP 3: Validate registry health.
    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semFreeWorkers_ == nullptr)
    {
        return WSAEINVAL;
    }

    // STEP 4: Locate the current worker record.
    WorkerEntry** found =
        registry_.find(
            candidate.workerId
        );

    if (found == nullptr ||
        *found == nullptr)
    {
        return 0;
    }

    WorkerEntry& worker =
        **found;

    // STEP 5: Reject stale timeout candidates.
    if (worker.sessionId !=
        candidate.sessionId ||

        worker.status ==
        WorkerStatus::DEAD ||

        worker.lastHeartbeatMs !=
        candidate.lastHeartbeatMs)
    {
        return 0;
    }

    // Revalidate expiration under both locks.
    if (!hasHeartbeatExpired(
        worker,
        nowMs,
        timeoutMs))
    {
        return 0;
    }

    // STEP 6: Validate internal worker state.
    if (worker.workerId !=
        candidate.workerId ||

        worker.workerSocket ==
        INVALID_SOCKET ||

        activeWorkers_ == 0 ||

        freeWorkerCount_ >
        activeWorkers_)
    {
        fatalError_ =
            ERROR_INVALID_DATA;

        return fatalError_;
    }

    if (worker.status ==
        WorkerStatus::FREE)
    {
        if (freeWorkerCount_ == 0 ||

            worker.currentRequestId != 0 ||

            worker.currentReservationId != 0)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            return fatalError_;
        }
    }
    else
    {
        if (freeWorkerCount_ >=
            activeWorkers_ ||

            worker.currentRequestId == 0 ||

            worker.currentReservationId == 0)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            return fatalError_;
        }
    }

    // STEP 7: Preserve the exact previous worker state.
    //
    // A BUSY worker may still own an unfinished request.
    // The caller must use this state for recovery processing.
    previousState =
        worker;

    // STEP 8: Update active and free worker counters.
    if (worker.status ==
        WorkerStatus::FREE)
    {
        --freeWorkerCount_;
    }

    --activeWorkers_;

    // STEP 9: Atomically invalidate the worker session.
    worker.status =
        WorkerStatus::DEAD;

    worker.workerSocket =
        INVALID_SOCKET;

    worker.currentRequestId = 0;

    worker.currentReservationId = 0;

    // Keep the physical queue and semaphore synchronized.
    // TD will discard any stale free worker token.
    //
    // TWR remains the owner of the actual worker connection.

    expired = true;

    return 0;
}