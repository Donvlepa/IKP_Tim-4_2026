#include "pch.h"

#include "WorkerRegistry.h"

namespace
{
    // Protects worker registry and queue state.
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

// Removes stale free worker tokens while preserving
// queue ordering and semaphore consistency.
int WorkerRegistry::purgeStaleFreeWorkers(
    std::size_t& removed
) noexcept
{
    removed = 0;

    RegistryLockGuard guard(lock_);

    // STEP 1: Validate registry health.
    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semFreeWorkers_ == nullptr)
    {
        return WSAEINVAL;
    }

    const std::size_t queueSize =
        freeWorkers_.size();

    // STEP 2: Validate queue and counter invariants.
    if (freeWorkerCount_ > activeWorkers_ ||

        queueSize < freeWorkerCount_ ||

        queueSize > maxQueueItems_ ||

        activeWorkers_ - freeWorkerCount_ >
        maxQueueItems_ - queueSize)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    // No stale tokens exist when the physical queue
    // size matches the number of free workers.
    if (queueSize == freeWorkerCount_)
    {
        return 0;
    }

    const std::size_t maximumRemovals =
        queueSize - freeWorkerCount_;

    std::size_t approvedRemovals = 0;

    // STEP 3: Inspect each physical queue token.
    //
    // The registry lock prevents changes to worker
    // records and queue nodes during traversal.
    removed =
        freeWorkers_.removeIf(
            [&](const FreeWorkerToken& token) noexcept
            {
                if (fatalError_ != 0)
                {
                    return false;
                }

                WorkerEntry** found =
                    registry_.find(token.workerId);

                WorkerEntry* worker =
                    found != nullptr
                    ? *found
                    : nullptr;

                const bool stale =
                    worker == nullptr ||

                    worker->sessionId !=
                    token.sessionId ||

                    worker->status !=
                    WorkerStatus::FREE;

                if (!stale)
                {
                    return false;
                }

                if (approvedRemovals >=
                    maximumRemovals)
                {
                    fatalError_ =
                        ERROR_INVALID_DATA;

                    return false;
                }

                // STEP 4: Claim one available semaphore signal.
                //
                // TD may already have consumed a signal
                // before acquiring the registry lock.
                //
                // Never wait while holding the registry.
                const DWORD waitResult =
                    WaitForSingleObject(
                        semFreeWorkers_,
                        0
                    );

                if (waitResult == WAIT_TIMEOUT)
                {
                    // Keep this token for later cleanup.
                    return false;
                }

                if (waitResult == WAIT_FAILED)
                {
                    fatalError_ =
                        static_cast<int>(
                            GetLastError()
                            );

                    return false;
                }

                if (waitResult != WAIT_OBJECT_0)
                {
                    fatalError_ =
                        ERROR_INVALID_DATA;

                    return false;
                }

                // STEP 5: Remove the stale queue node.
                // Its semaphore signal is already consumed.
                ++approvedRemovals;

                return true;
            }
        );

    // STEP 6: Verify final physical queue state.
    if (removed != approvedRemovals ||

        freeWorkers_.size() !=
        queueSize - removed ||

        freeWorkers_.size() <
        freeWorkerCount_)
    {
        if (fatalError_ == 0)
        {
            fatalError_ =
                ERROR_INVALID_DATA;
        }
    }

    return fatalError_;
}