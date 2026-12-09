#pragma once

#include <winsock2.h>
#include <Windows.h>

#include <cstdint>
#include <cstddef>

#include "WorkerEntry.h"
#include "HashMap.h"
#include "Queue.h"

// Identifies a specific worker session in the free worker queue.
struct FreeWorkerToken
{
    uint64_t workerId = 0;
    uint64_t sessionId = 0;
};

// Identifies a specific worker reservation.
struct WorkerReservation
{
    uint64_t workerId = 0;
    uint64_t sessionId = 0;
    uint64_t requestId = 0;
    uint64_t reservationId = 0;
};

// Identifies a potentially expired worker session.
// Does not provide access to the worker socket.
struct WorkerHeartbeatTimeout
{
    uint64_t workerId = 0;
    uint64_t sessionId = 0;
    uint64_t lastHeartbeatMs = 0;
};

namespace WorkerRegistryDetail
{
    // Owns an exclusive session lock on the calling thread.
    class SessionLockGuard
    {
    public:
        SessionLockGuard() noexcept = default;

        explicit SessionLockGuard(
            SRWLOCK& lock
        ) noexcept
        {
            acquire(lock);
        }

        ~SessionLockGuard() noexcept
        {
            release();
        }

        SessionLockGuard(
            const SessionLockGuard&
        ) = delete;

        SessionLockGuard& operator=(
            const SessionLockGuard&
            ) = delete;

        SessionLockGuard(
            SessionLockGuard&&
        ) = delete;

        SessionLockGuard& operator=(
            SessionLockGuard&&
            ) = delete;

        bool acquire(SRWLOCK& lock) noexcept
        {
            if (lock_ != nullptr)
            {
                return false;
            }

            AcquireSRWLockExclusive(&lock);

            lock_ = &lock;

            return true;
        }

        void release() noexcept
        {
            if (lock_ != nullptr)
            {
                SRWLOCK* acquiredLock = lock_;

                lock_ = nullptr;

                ReleaseSRWLockExclusive(
                    acquiredLock
                );
            }
        }

        bool isLocked() const noexcept
        {
            return lock_ != nullptr;
        }

    private:
        SRWLOCK* lock_ = nullptr;
    };
}

class WorkerRegistry;

// Protects a borrowed worker socket against session invalidation.
// The lease must be acquired and released on the same thread.
// The worker registry must outlive the lease.
class WorkerSendLease
{
public:
    WorkerSendLease() noexcept = default;

    ~WorkerSendLease() noexcept
    {
        release();
    }

    WorkerSendLease(
        const WorkerSendLease&
    ) = delete;

    WorkerSendLease& operator=(
        const WorkerSendLease&
        ) = delete;

    WorkerSendLease(
        WorkerSendLease&&
    ) = delete;

    WorkerSendLease& operator=(
        WorkerSendLease&&
        ) = delete;

    // Checks whether the lease currently protects a socket.
    bool isActive() const noexcept
    {
        return guard_.isLocked() &&
            socket_ != INVALID_SOCKET;
    }

    // Returns a borrowed socket valid only during the lease.
    SOCKET getSocket() const noexcept
    {
        return socket_;
    }

    // Releases socket access and the session lock.
    void release() noexcept
    {
        socket_ = INVALID_SOCKET;

        guard_.release();
    }

private:
    friend class WorkerRegistry;

    WorkerRegistryDetail::SessionLockGuard guard_;

    SOCKET socket_ = INVALID_SOCKET;
};

// Owns worker records, the free worker queue and its semaphore.
// Does not own or close worker sockets.
class WorkerRegistry
{
public:
    static constexpr std::size_t MAX_WORKER_RECORDS = 20000;
    static constexpr std::size_t MAX_QUEUE_ITEMS = 20000;

    explicit WorkerRegistry(
        std::size_t maxWorkers = MAX_WORKER_RECORDS,
        std::size_t maxQueueItems = MAX_QUEUE_ITEMS
    );

    ~WorkerRegistry() noexcept;

    WorkerRegistry(const WorkerRegistry&) = delete;

    WorkerRegistry& operator=(const WorkerRegistry&) = delete;

    WorkerRegistry(WorkerRegistry&&) = delete;

    WorkerRegistry& operator=(WorkerRegistry&&) = delete;

    // Checks registry initialization and internal health.
    bool isValid() noexcept;

    // Registers a new worker session and adds a free worker token.
    // Returns zero on success or an error code.
    int registerWorker(
        uint64_t workerId,
        SOCKET workerSocket,
        uint64_t heartbeatTimeMs,
        uint64_t& sessionId
    );

    // Returns a synchronized worker record copy.
    bool getWorker(
        uint64_t workerId,
        WorkerEntry& information
    ) noexcept;

    // Updates heartbeat time only for the active session.
    bool updateHeartbeat(
        uint64_t workerId,
        uint64_t sessionId,
        uint64_t heartbeatTimeMs
    ) noexcept;

    // Collects potentially expired FREE and BUSY sessions.
    // Uses caller-owned storage and does not modify worker state.
    //
    // Returns WSAENOBUFS if capacity is insufficient.
    // In that case, count contains the required capacity
    // and the output array remains unchanged.
    //
    // A null output pointer is allowed only with zero capacity.
    int collectExpiredWorkers(
        uint64_t nowMs,
        uint32_t timeoutMs,
        WorkerHeartbeatTimeout* candidates,
        std::size_t capacity,
        std::size_t& count
    ) noexcept;

    // Revalidates and expires one heartbeat timeout candidate.
    //
    // Waits for an active worker session lease to finish.
    // A refreshed heartbeat or a different session invalidates
    // the candidate.
    //
    // Returns zero with expired == false for a stale candidate.
    // On expiration, returns the previous worker state.
    //
    // Does not close the socket or recover an unfinished request.
    int expireWorker(
        const WorkerHeartbeatTimeout& candidate,
        uint64_t nowMs,
        uint32_t timeoutMs,
        WorkerEntry& previousState,
        bool& expired
    ) noexcept;

    // Marks the matching active session as DEAD.
    // Waits for any active send lease to be released.
    // Returns its previous state for future recovery processing.
    bool markDead(
        uint64_t workerId,
        uint64_t sessionId,
        WorkerEntry& previousState
    ) noexcept;

    // Returns the first physical queue item without removing it.
    // The returned token may represent a stale worker session.
    bool peekFreeWorker(
        FreeWorkerToken& token
    ) noexcept;

    // Checks whether a token identifies a currently free worker.
    bool isFreeWorker(
        const FreeWorkerToken& token
    ) noexcept;

    // Reserves a free worker for the specified request.
    // Discards stale queue tokens.
    // Leaves the output unchanged on failure.
    int reserveFreeWorker(
        uint64_t requestId,
        WorkerReservation& reservation,
        DWORD timeoutMs = 0
    ) noexcept;

    // Releases a matching worker reservation.
    // Appends the worker to the end of the free queue.
    // Waits for any active send lease to be released.
    int releaseReservation(
        const WorkerReservation& reservation
    ) noexcept;

    // Acquires protected socket access for a matching reservation.
    // The output lease must be inactive.
    // No registry lock is held when this operation returns.
    int acquireSendLease(
        const WorkerReservation& reservation,
        WorkerSendLease& lease
    ) noexcept;

    // Returns the total number of records, including DEAD workers.
    std::size_t size() noexcept;

    std::size_t getActiveWorkerCount() noexcept;

    std::size_t getFreeWorkerCount() noexcept;

    // Returns the physical queue size, including stale tokens.
    std::size_t getFreeQueueSize() noexcept;

    // Returns a borrowed semaphore handle.
    HANDLE getFreeWorkersSemaphore() const noexcept;

    int getFatalError() noexcept;

private:
    static constexpr std::size_t SESSION_LOCK_COUNT = 64;

    HashMap<WorkerEntry*> registry_;

    Queue<FreeWorkerToken> freeWorkers_;

    CRITICAL_SECTION lock_;

    SRWLOCK sessionLocks_[SESSION_LOCK_COUNT];

    HANDLE semFreeWorkers_;

    std::size_t maxWorkers_;

    std::size_t maxQueueItems_;

    std::size_t activeWorkers_;

    std::size_t freeWorkerCount_;

    uint64_t nextSessionId_;

    int fatalError_;

    // Generates unique worker reservation identifiers.
    uint64_t nextReservationId_ = 1;

    // Returns the session lock associated with a worker ID.
    SRWLOCK& selectSessionLock(
        uint64_t workerId
    ) noexcept;

    // Restores a semaphore signal while holding the registry lock.
    int restoreFreeWorkerSignalLocked() noexcept;
};