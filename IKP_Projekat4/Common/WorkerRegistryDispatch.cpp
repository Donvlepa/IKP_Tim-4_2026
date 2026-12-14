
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
}

// Restores one free worker semaphore signal.
int WorkerRegistry::restoreFreeWorkerSignalLocked()
noexcept
{
    if (!ReleaseSemaphore(
        semFreeWorkers_,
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

// Reserves an available worker for a request.
int WorkerRegistry::reserveFreeWorker(
    uint64_t requestId,
    WorkerReservation& reservation,
    DWORD timeoutMs
) noexcept
{
    // STEP 1: Validate parameters and registry health.
    if (requestId == 0)
    {
        return WSAEINVAL;
    }

    {
        WorkerRegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            return fatalError_;
        }

        if (!registry_.isValid() ||
            semFreeWorkers_ == nullptr)
        {
            return WSAEINVAL;
        }
    }

    const uint64_t startTime =
        GetTickCount64();

    std::size_t staleDiscarded = 0;

    // STEP 2: Search for a valid free worker.
    while (true)
    {
        DWORD remainingTimeout = timeoutMs;

        // Maintain one timeout across all stale tokens.
        if (timeoutMs != 0 &&
            timeoutMs != INFINITE)
        {
            const uint64_t elapsed =
                GetTickCount64() - startTime;

            if (elapsed >= timeoutMs)
            {
                return WSAEWOULDBLOCK;
            }

            remainingTimeout =
                timeoutMs -
                static_cast<DWORD>(elapsed);
        }

        // Bound the amount of work in non-blocking mode.
        if (timeoutMs == 0 &&
            staleDiscarded >= maxQueueItems_)
        {
            return WSAEWOULDBLOCK;
        }

        // Wait without holding the registry lock.
        const DWORD waitResult =
            WaitForSingleObject(
                semFreeWorkers_,
                remainingTimeout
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

        // One physical queue signal has been consumed.
        WorkerRegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            restoreFreeWorkerSignalLocked();

            return fatalError_;
        }

        // STEP 3: Inspect the first physical queue token.
        FreeWorkerToken token;

        if (!freeWorkers_.peek(token))
        {
            fatalError_ = ERROR_INVALID_DATA;

            restoreFreeWorkerSignalLocked();

            return fatalError_;
        }

        WorkerEntry** found =
            registry_.find(token.workerId);

        WorkerEntry* worker =
            found != nullptr
            ? *found
            : nullptr;

        // STEP 4: Discard stale worker session tokens.
        if (worker == nullptr ||
            worker->sessionId != token.sessionId ||
            worker->status != WorkerStatus::FREE)
        {
            if (!freeWorkers_.dequeue(token))
            {
                fatalError_ = ERROR_INVALID_DATA;

                restoreFreeWorkerSignalLocked();

                return fatalError_;
            }

            ++staleDiscarded;

            // The stale token and its semaphore
            // signal have both been removed.
            continue;
        }

        // STEP 5: Validate the free worker state.
        if (worker->workerId != token.workerId ||
            worker->workerSocket == INVALID_SOCKET ||
            worker->currentRequestId != 0 ||
            worker->currentReservationId != 0 ||
            freeWorkerCount_ == 0)
        {
            fatalError_ = ERROR_INVALID_DATA;

            restoreFreeWorkerSignalLocked();

            return fatalError_;
        }

        // Prevent reservation identifier reuse.
        if (nextReservationId_ == 0)
        {
            fatalError_ = ERROR_ARITHMETIC_OVERFLOW;

            restoreFreeWorkerSignalLocked();

            return fatalError_;
        }

        // STEP 6: Remove the valid worker token.
        if (!freeWorkers_.dequeue(token))
        {
            fatalError_ = ERROR_INVALID_DATA;

            restoreFreeWorkerSignalLocked();

            return fatalError_;
        }

        // STEP 7: Atomically transition FREE to BUSY.
        worker->status = WorkerStatus::BUSY;

        worker->currentRequestId = requestId;

        worker->currentReservationId =
            nextReservationId_;

        --freeWorkerCount_;

        ++nextReservationId_;

        // STEP 8: Return reservation metadata.
        reservation.workerId =
            worker->workerId;

        reservation.sessionId =
            worker->sessionId;

        reservation.requestId =
            worker->currentRequestId;

        reservation.reservationId =
            worker->currentReservationId;

        return 0;
    }
}

// Releases a matching worker reservation.
int WorkerRegistry::releaseReservation(
    const WorkerReservation& reservation
) noexcept
{
    // STEP 1: Validate reservation identifiers.
    if (reservation.workerId == 0 ||
        reservation.sessionId == 0 ||
        reservation.requestId == 0 ||
        reservation.reservationId == 0)
    {
        return WSAEINVAL;
    }

    // Prevent reassignment while the socket is being used.
    // Always acquire the session lock before the registry lock.
    WorkerRegistryDetail::SessionLockGuard sessionGuard(
        selectSessionLock(reservation.workerId)
    );

    WorkerRegistryLockGuard guard(lock_);

    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semFreeWorkers_ == nullptr)
    {
        return WSAEINVAL;
    }

    // STEP 2: Find the worker record.
    WorkerEntry** found =
        registry_.find(reservation.workerId);

    if (found == nullptr ||
        *found == nullptr)
    {
        return WSAEINVAL;
    }

    WorkerEntry& worker =
        **found;

    // STEP 3: Reject stale or duplicate releases.
    if (worker.sessionId != reservation.sessionId ||
        worker.status != WorkerStatus::BUSY ||
        worker.currentRequestId != reservation.requestId ||
        worker.currentReservationId !=
        reservation.reservationId)
    {
        return WSAEINVAL;
    }

    // STEP 4: Validate internal state and capacity.
    if (worker.workerSocket == INVALID_SOCKET ||
        freeWorkerCount_ >= activeWorkers_ ||
        freeWorkers_.size() >= maxQueueItems_)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    FreeWorkerToken token;

    token.workerId =
        worker.workerId;

    token.sessionId =
        worker.sessionId;

    // STEP 5: Append the worker to the free queue.
    // Preserve the BUSY state if allocation fails.
    if (!freeWorkers_.enqueue(token))
    {
        return WSAENOBUFS;
    }

    // STEP 6: Atomically transition BUSY to FREE.
    worker.status =
        WorkerStatus::FREE;

    worker.currentRequestId = 0;

    worker.currentReservationId = 0;

    ++freeWorkerCount_;

    // STEP 7: Publish one new free worker signal.
    return restoreFreeWorkerSignalLocked();
}
