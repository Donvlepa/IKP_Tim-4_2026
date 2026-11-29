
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

// Maps a worker identifier to a session lock.
SRWLOCK& WorkerRegistry::selectSessionLock(
    uint64_t workerId
) noexcept
{
    const std::size_t index =
        static_cast<std::size_t>(
            workerId % SESSION_LOCK_COUNT
            );

    return sessionLocks_[index];
}

// Acquires protected socket access for a valid reservation.
int WorkerRegistry::acquireSendLease(
    const WorkerReservation& reservation,
    WorkerSendLease& lease
) noexcept
{
    // STEP 1: Validate the output lease.
    if (lease.guard_.isLocked())
    {
        return WSAEALREADY;
    }

    // STEP 2: Validate reservation identifiers.
    if (reservation.workerId == 0 ||
        reservation.sessionId == 0 ||
        reservation.requestId == 0 ||
        reservation.reservationId == 0)
    {
        return WSAEINVAL;
    }

    // STEP 3: Acquire the session lock first.
    if (!lease.guard_.acquire(
        selectSessionLock(reservation.workerId)))
    {
        return WSAEALREADY;
    }

    int result = 0;

    {
        // STEP 4: Validate registry state and reservation identity.
        WorkerRegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            result = fatalError_;
        }
        else if (!registry_.isValid() ||
            semFreeWorkers_ == nullptr)
        {
            result = WSAEINVAL;
        }
        else
        {
            WorkerEntry** found =
                registry_.find(reservation.workerId);

            if (found == nullptr ||
                *found == nullptr)
            {
                result = WSAEINVAL;
            }
            else
            {
                const WorkerEntry& worker =
                    **found;

                if (worker.workerId !=
                    reservation.workerId ||
                    worker.sessionId !=
                    reservation.sessionId ||
                    worker.status !=
                    WorkerStatus::BUSY ||
                    worker.currentRequestId !=
                    reservation.requestId ||
                    worker.currentReservationId !=
                    reservation.reservationId)
                {
                    result = WSAEINVAL;
                }
                else if (worker.workerSocket ==
                    INVALID_SOCKET)
                {
                    result = WSAENOTSOCK;
                }
                else
                {
                    // STEP 5: Borrow the protected socket.
                    lease.socket_ =
                        worker.workerSocket;
                }
            }
        }
    }

    // The registry lock has been released.
    // The session lock remains held on success.

    if (result != 0)
    {
        lease.release();

        return result;
    }

    return 0;
}
