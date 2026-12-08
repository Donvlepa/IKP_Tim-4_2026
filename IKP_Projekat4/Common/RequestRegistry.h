#pragma once

#include <winsock2.h>
#include <Windows.h>

#include <cstdint>
#include <cstddef>

#include "HashMap.h"
#include "Queue.h"
#include "RequestEntry.h"
#include "Payloads.h"
#include "PriorityScheduler.h"

// Contains a safe copy of registered request metadata.
struct RegisteredRequestInfo
{
    uint64_t lbRequestId = 0;
    uint64_t clientRequestId = 0;

    uint64_t userSessionId = 0;

    SOCKET userSocket = INVALID_SOCKET;

    Priority priority = Priority::LOW;

    RequestStatus status = RequestStatus::QUEUED;

    uint64_t attemptId = 0;
    uint64_t assignedWorkerId = 0;

    bool userConnected = false;
    bool responseSent = false;

    uint32_t dataSize = 0;
};

// Describes a request reserved by the dispatcher.
struct RequestReservation
{
    uint64_t lbRequestId = 0;

    Priority priority = Priority::LOW;

    PriorityQueueState queuesBefore
    {
        false, false, false
    };
};

// Describes a started request assignment.
struct RequestAssignment
{
    uint64_t lbRequestId = 0;
    uint64_t attemptId = 0;
    uint64_t workerId = 0;

    Priority priority = Priority::LOW;

    PriorityQueueState queuesAfter
    {
        false, false, false
    };
};

// Describes the outcome of one response delivery operation.
enum class ResponseDeliveryStatus
{
    Idle,
    Sent,
    SkippedDisconnected,
    TransportFailed,
    Fatal
};

// Contains response delivery information.
struct ResponseDeliveryResult
{
    ResponseDeliveryStatus status =
        ResponseDeliveryStatus::Idle;

    uint64_t lbRequestId = 0;
    uint64_t clientRequestId = 0;
    uint64_t userSessionId = 0;

    std::size_t bytesSent = 0;

    int error = 0;
    int shutdownError = 0;
};

// Owns request entries, priority queues and response queue.
// Does not own or close user sockets.
class RequestRegistry
{
public:
    static constexpr std::size_t MAX_REQUESTS = 20000;

    explicit RequestRegistry(
        std::size_t maxRequests = MAX_REQUESTS
    );

    ~RequestRegistry() noexcept;

    RequestRegistry(const RequestRegistry&) = delete;

    RequestRegistry& operator=(
        const RequestRegistry&) = delete;

    RequestRegistry(RequestRegistry&&) = delete;

    RequestRegistry& operator=(
        RequestRegistry&&) = delete;

    // Checks registry initialization and internal health.
    bool isValid() noexcept;

    // Registers a request and appends its ID to a priority queue.
    int submit(
        SOCKET userSocket,
        uint64_t userSessionId,
        const RequestPayload& request,
        uint64_t& lbRequestId
    );

    // Returns a synchronized copy of request metadata.
    bool getRequest(
        uint64_t lbRequestId,
        RegisteredRequestInfo& information
    ) noexcept;

    // Copies request data into caller-owned memory.
    bool copyRequestData(
        uint64_t lbRequestId,
        uint8_t* output,
        std::size_t capacity,
        uint32_t& bytesCopied
    ) noexcept;

    // Marks requests belonging to a disconnected user session.
    // Waits for an active response send to finish.
    // TUR must call this before closing the user socket.
    std::size_t markUserDisconnected(
        uint64_t userSessionId
    ) noexcept;

    // Returns the first queued request without removing it.
    bool peekNext(
        Priority priority,
        uint64_t& lbRequestId
    ) noexcept;

    // Waits for a request signal and reserves a queue head.
    // Only the dispatcher may own a request reservation.
    int reserveNext(
        const PriorityScheduler& scheduler,
        RequestReservation& reservation,
        DWORD timeoutMs = 0
    ) noexcept;

    // Cancels a reservation and restores its signal.
    int cancelReservation(
        uint64_t lbRequestId
    ) noexcept;

    // Removes a reserved request and starts an assignment.
    // On failure the request reservation remains active.
    int startAssignment(
        uint64_t lbRequestId,
        uint64_t workerId,
        RequestAssignment& assignment
    ) noexcept;

    // Returns an active assignment to its original queue.
    int requeueAssignment(
        uint64_t lbRequestId,
        uint64_t workerId,
        uint64_t attemptId
    ) noexcept;

    // Atomically stores a completed result and queues a response.
    // The caller must validate and protect the worker session.
    int completeAssignment(
        uint64_t workerId,
        const ResultPayload& result
    ) noexcept;

    // Copies a completed result into caller-owned memory.
    bool copyResultData(
        uint64_t lbRequestId,
        uint8_t* output,
        std::size_t capacity,
        uint32_t& bytesCopied
    ) noexcept;

    // Waits for and delivers one queued response.
    // Only the output thread may call this operation.
    // No registry lock is held during network transmission.
    // A failed transmission is never retried.
    ResponseDeliveryResult deliverNextResponse(
        DWORD waitTimeoutMs = 0,
        uint32_t sendTimeoutMs = 2000
    );

    std::size_t size() noexcept;

    std::size_t getQueueSize(
        Priority priority
    ) noexcept;

    std::size_t getResponseQueueSize() noexcept;

    // Returns borrowed semaphore handles.
    HANDLE getRequestsSemaphore() const noexcept;

    HANDLE getResponsesSemaphore() const noexcept;

    // Returns a fatal internal synchronization error.
    int getFatalError() noexcept;

private:
    static constexpr std::size_t USER_SESSION_LOCK_COUNT = 64;

    // Protects a user session against concurrent socket closure.
    class UserSessionGuard
    {
    public:
        explicit UserSessionGuard(
            SRWLOCK& lock
        ) noexcept
            : lock_(lock)
        {
            AcquireSRWLockExclusive(&lock_);
        }

        ~UserSessionGuard() noexcept
        {
            ReleaseSRWLockExclusive(&lock_);
        }

        UserSessionGuard(
            const UserSessionGuard&
        ) = delete;

        UserSessionGuard& operator=(
            const UserSessionGuard&
            ) = delete;

    private:
        SRWLOCK& lock_;
    };

    struct StoredRequest
    {
        RequestEntry entry;

        uint64_t userSessionId = 0;

        // Owns the completed result.
        uint8_t* resultData = nullptr;

        uint32_t resultSize = 0;

        StoredRequest() = default;

        ~StoredRequest() noexcept
        {
            delete[] resultData;
        }

        StoredRequest(
            const StoredRequest&
        ) = delete;

        StoredRequest& operator=(
            const StoredRequest&
            ) = delete;
    };

    HashMap<StoredRequest*> registry_;

    Queue<uint64_t> qh_;
    Queue<uint64_t> qm_;
    Queue<uint64_t> ql_;

    // Contains completed request identifiers.
    Queue<uint64_t> responseQueue_;

    CRITICAL_SECTION lock_;

    SRWLOCK userSessionLocks_[
        USER_SESSION_LOCK_COUNT
    ];

    HANDLE semRequests_;

    HANDLE semResponses_;

    std::size_t maxRequests_;

    uint64_t nextRequestId_;

    int fatalError_;

    // Zero means that no request is reserved.
    uint64_t reservedRequestId_ = 0;

    Queue<uint64_t>* selectQueue(
        Priority priority
    ) noexcept;

    SRWLOCK& selectUserSessionLock(
        uint64_t userSessionId
    ) noexcept;

    // Requires both the user session and registry locks.
    std::size_t markUserDisconnectedLocked(
        uint64_t userSessionId
    ) noexcept;

    // Requires the registry lock.
    int restoreRequestSignalLocked() noexcept;
};