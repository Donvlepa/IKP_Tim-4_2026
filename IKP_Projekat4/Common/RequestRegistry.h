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

    // High-resolution queue waiting measurements.
    LONGLONG admittedAtTicks = 0;
    LONGLONG firstAssignedAtTicks = 0;
    uint64_t firstAssignmentOrder = 0;
};

// Describes a request reserved by the dispatcher.
struct RequestReservation
{
    uint64_t lbRequestId = 0;
    Priority priority = Priority::LOW;
    PriorityQueueState queuesBefore{ false, false, false };
};

// Describes a started request assignment.
struct RequestAssignment
{
    uint64_t lbRequestId = 0;
    uint64_t attemptId = 0;
    uint64_t workerId = 0;

    Priority priority = Priority::LOW;
    PriorityQueueState queuesAfter{ false, false, false };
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
    ResponseDeliveryStatus status = ResponseDeliveryStatus::Idle;

    uint64_t lbRequestId = 0;
    uint64_t clientRequestId = 0;
    uint64_t userSessionId = 0;

    std::size_t bytesSent = 0;

    int error = 0;
    int shutdownError = 0;

    // Meaningful after a response has been selected.
    ResponseStatus responseStatus = ResponseStatus::SUCCESS;
};

// Contains an atomic snapshot of outstanding system work.
struct RequestDrainSnapshot
{
    bool valid = false;

    std::size_t totalRequests = 0;

    std::size_t queuedRequests = 0;
    std::size_t inProgressRequests = 0;
    std::size_t completedRequests = 0;
    std::size_t cancelledRequests = 0;

    std::size_t queuedHighRequests = 0;
    std::size_t queuedMediumRequests = 0;
    std::size_t queuedLowRequests = 0;

    std::size_t queuedResponses = 0;
    std::size_t activeResponses = 0;

    std::size_t sentResponses = 0;
    std::size_t undeliveredResponses = 0;

    uint64_t reservedRequestId = 0;
    uint64_t activeResponseId = 0;

    std::size_t getUnfinishedRequestCount() const noexcept
    {
        return queuedRequests + inProgressRequests;
    }

    std::size_t getPendingResponseCount() const noexcept
    {
        return queuedResponses + activeResponses;
    }

    bool isProcessingComplete() const noexcept
    {
        return valid &&
            getUnfinishedRequestCount() == 0 &&
            reservedRequestId == 0;
    }

    // Requires admission to be disabled before final use.
    bool isDrained() const noexcept
    {
        return isProcessingComplete() &&
            getPendingResponseCount() == 0;
    }
};

// Reports the number of committed cancellation operations.
struct RequestCancellationResult
{
    std::size_t cancelledQueued = 0;
    std::size_t cancelledInProgress = 0;

    std::size_t getTotalCancelled() const noexcept
    {
        return cancelledQueued + cancelledInProgress;
    }
};

// Owns request entries, priority queues and response queue.
// Does not own or close user sockets.
class RequestRegistry
{
public:
    static constexpr std::size_t MAX_REQUESTS = 20000;

    explicit RequestRegistry(std::size_t maxRequests = MAX_REQUESTS);
    ~RequestRegistry() noexcept;

    RequestRegistry(const RequestRegistry&) = delete;
    RequestRegistry& operator=(const RequestRegistry&) = delete;

    RequestRegistry(RequestRegistry&&) = delete;
    RequestRegistry& operator=(RequestRegistry&&) = delete;

    bool isValid() noexcept;

    // Registers a request and appends its ID to a priority queue.
    int submit(
        SOCKET userSocket,
        uint64_t userSessionId,
        const RequestPayload& request,
        uint64_t& lbRequestId
    );

    bool getRequest(
        uint64_t lbRequestId,
        RegisteredRequestInfo& information
    ) noexcept;

    bool copyRequestData(
        uint64_t lbRequestId,
        uint8_t* output,
        std::size_t capacity,
        uint32_t& bytesCopied
    ) noexcept;

    // TUR must call this before closing the user socket.
    std::size_t markUserDisconnected(uint64_t userSessionId) noexcept;

    bool peekNext(
        Priority priority,
        uint64_t& lbRequestId
    ) noexcept;

    // Only the dispatcher may own a request reservation.
    int reserveNext(
        const PriorityScheduler& scheduler,
        RequestReservation& reservation,
        DWORD timeoutMs = 0
    ) noexcept;

    int cancelReservation(uint64_t lbRequestId) noexcept;

    int startAssignment(
        uint64_t lbRequestId,
        uint64_t workerId,
        RequestAssignment& assignment
    ) noexcept;

    int requeueAssignment(
        uint64_t lbRequestId,
        uint64_t workerId,
        uint64_t attemptId
    ) noexcept;

    // The caller must validate and protect the worker session.
    int completeAssignment(
        uint64_t workerId,
        const ResultPayload& result
    ) noexcept;

    bool copyResultData(
        uint64_t lbRequestId,
        uint8_t* output,
        std::size_t capacity,
        uint32_t& bytesCopied
    ) noexcept;

    // Only the output thread may call this operation.
    // A failed transmission is never retried.
    ResponseDeliveryResult deliverNextResponse(
        DWORD waitTimeoutMs = 0,
        uint32_t sendTimeoutMs = 2000
    );

    // Returns a consistent snapshot of outstanding work.
    int getDrainSnapshot(RequestDrainSnapshot& snapshot) noexcept;

    // Cancels all QUEUED and IN_PROGRESS requests.
    //
    // Preconditions:
    // - Request admission has been disabled.
    // - TD, TM and TWR have stopped and been joined.
    // - No dispatcher semaphore signal is outstanding.
    //
    // TO may remain active during cancellation.
    // Completed requests remain unchanged.
    // Partial progress is reported on allocation failure.
    int cancelUnfinishedRequests(
        RequestCancellationResult& result
    ) noexcept;

    std::size_t size() noexcept;
    std::size_t getQueueSize(Priority priority) noexcept;
    std::size_t getResponseQueueSize() noexcept;

    HANDLE getRequestsSemaphore() const noexcept;
    HANDLE getResponsesSemaphore() const noexcept;

    int getFatalError() noexcept;

private:
    static constexpr std::size_t USER_SESSION_LOCK_COUNT = 64;

    // Protects a user session against concurrent socket closure.
    class UserSessionGuard
    {
    public:
        explicit UserSessionGuard(SRWLOCK& lock) noexcept
            : lock_(lock)
        {
            AcquireSRWLockExclusive(&lock_);
        }

        ~UserSessionGuard() noexcept
        {
            ReleaseSRWLockExclusive(&lock_);
        }

        UserSessionGuard(const UserSessionGuard&) = delete;
        UserSessionGuard& operator=(const UserSessionGuard&) = delete;

    private:
        SRWLOCK& lock_;
    };

    struct StoredRequest
    {
        RequestEntry entry;

        uint64_t userSessionId = 0;

        uint8_t* resultData = nullptr;
        uint32_t resultSize = 0;

        // True after a terminal response delivery outcome.
        bool responseHandled = false;

        // Preserve original waiting measurements across retries.
        LONGLONG admittedAtTicks = 0;
        LONGLONG firstAssignedAtTicks = 0;
        uint64_t firstAssignmentOrder = 0;

        StoredRequest() = default;

        ~StoredRequest() noexcept
        {
            delete[] resultData;
        }

        StoredRequest(const StoredRequest&) = delete;
        StoredRequest& operator=(const StoredRequest&) = delete;
    };

    HashMap<StoredRequest*> registry_;

    Queue<uint64_t> qh_;
    Queue<uint64_t> qm_;
    Queue<uint64_t> ql_;
    Queue<uint64_t> responseQueue_;

    CRITICAL_SECTION lock_;

    SRWLOCK userSessionLocks_[USER_SESSION_LOCK_COUNT];

    HANDLE semRequests_;
    HANDLE semResponses_;

    std::size_t maxRequests_;
    uint64_t nextRequestId_;
    int fatalError_;

    // Zero means that no request is reserved.
    uint64_t reservedRequestId_ = 0;

    // Zero means that no response delivery is active.
    uint64_t activeResponseId_ = 0;

    // Monotonic sequence of first assignment attempts.
    uint64_t firstAssignmentCount_ = 0;

    Queue<uint64_t>* selectQueue(Priority priority) noexcept;

    SRWLOCK& selectUserSessionLock(uint64_t userSessionId) noexcept;

    // Requires both the user session and registry locks.
    std::size_t markUserDisconnectedLocked(
        uint64_t userSessionId
    ) noexcept;

    // Requires the registry lock.
    int restoreRequestSignalLocked() noexcept;
};