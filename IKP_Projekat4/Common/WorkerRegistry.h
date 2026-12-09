#pragma once

#include <winsock2.h>
#include <Windows.h>

#include <cstdint>
#include <cstddef>

#include "WorkerEntry.h"
#include "HashMap.h"
#include "Queue.h"

class RequestRegistry;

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
struct WorkerHeartbeatTimeout
{
    uint64_t workerId = 0;
    uint64_t sessionId = 0;
    uint64_t lastHeartbeatMs = 0;
};

// Contains the outcome of a worker failure recovery operation.
struct WorkerFailureResult
{
    bool invalidated = false;

    bool requestRequeued = false;

    WorkerEntry previousState;

    uint64_t attemptId = 0;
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

    bool isActive() const noexcept
    {
        return guard_.isLocked() &&
            socket_ != INVALID_SOCKET;
    }

    SOCKET getSocket() const noexcept
    {
        return socket_;
    }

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

    bool isValid() noexcept;

    // Registers a new worker session.
    int registerWorker(
        uint64_t workerId,
        SOCKET workerSocket,
        uint64_t heartbeatTimeMs,
        uint64_t& sessionId
    );

    bool getWorker(
        uint64_t workerId,
        WorkerEntry& information
    ) noexcept;

    // Updates heartbeat time for the matching active session.
    bool updateHeartbeat(
        uint64_t workerId,
        uint64_t sessionId,
        uint64_t heartbeatTimeMs
    ) noexcept;

    // Collects potentially expired FREE and BUSY sessions.
    // Does not modify worker state.
    // Returns the required capacity on WSAENOBUFS.
    int collectExpiredWorkers(
        uint64_t nowMs,
        uint32_t timeoutMs,
        WorkerHeartbeatTimeout* candidates,
        std::size_t capacity,
        std::size_t& count
    ) noexcept;

    // Expires a candidate without request recovery.
    // Retained for standalone registry operations.
    int expireWorker(
        const WorkerHeartbeatTimeout& candidate,
        uint64_t nowMs,
        uint32_t timeoutMs,
        WorkerEntry& previousState,
        bool& expired
    ) noexcept;

    // Invalidates a matching session without request recovery.
    // Used by standalone registry operations and dispatcher
    // rollback after an already requeued assignment.
    bool markDead(
        uint64_t workerId,
        uint64_t sessionId,
        WorkerEntry& previousState
    ) noexcept;

    // Invalidates a disconnected worker and recovers its request.
    //
    // A stale or duplicate session event returns zero
    // with result.invalidated == false.
    //
    // Does not close the worker socket.
    int recoverDisconnectedWorker(
        RequestRegistry& requests,
        uint64_t workerId,
        uint64_t sessionId,
        WorkerFailureResult& result
    ) noexcept;

    // Revalidates a heartbeat timeout and recovers its request.
    //
    // A refreshed heartbeat or a different session
    // prevents worker invalidation.
    int recoverExpiredWorker(
        RequestRegistry& requests,
        const WorkerHeartbeatTimeout& candidate,
        uint64_t nowMs,
        uint32_t timeoutMs,
        WorkerFailureResult& result
    ) noexcept;

    // Returns the first physical queue item.
    bool peekFreeWorker(
        FreeWorkerToken& token
    ) noexcept;

    bool isFreeWorker(
        const FreeWorkerToken& token
    ) noexcept;

    // Reserves a free worker and discards stale queue tokens.
    int reserveFreeWorker(
        uint64_t requestId,
        WorkerReservation& reservation,
        DWORD timeoutMs = 0
    ) noexcept;

    // Releases a matching worker reservation.
    int releaseReservation(
        const WorkerReservation& reservation
    ) noexcept;

    // Acquires protected socket access for a reservation.
    int acquireSendLease(
        const WorkerReservation& reservation,
        WorkerSendLease& lease
    ) noexcept;

    std::size_t size() noexcept;

    std::size_t getActiveWorkerCount() noexcept;

    std::size_t getFreeWorkerCount() noexcept;

    std::size_t getFreeQueueSize() noexcept;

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

    uint64_t nextReservationId_ = 1;

    SRWLOCK& selectSessionLock(
        uint64_t workerId
    ) noexcept;

    int restoreFreeWorkerSignalLocked() noexcept;

    // Shared recovery operation for both failure causes.
    //
    // A null timeout candidate indicates disconnection.
    int recoverWorkerFailure(
        RequestRegistry& requests,
        uint64_t workerId,
        uint64_t sessionId,
        const WorkerHeartbeatTimeout* candidate,
        uint64_t nowMs,
        uint32_t timeoutMs,
        WorkerFailureResult& result
    ) noexcept;

    // Recovers an unfinished assignment while the worker
    // session and worker registry locks are held.
    int recoverAssignmentLocked(
        RequestRegistry& requests,
        WorkerFailureResult& result
    ) noexcept;
};