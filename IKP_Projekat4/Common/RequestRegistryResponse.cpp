#include "pch.h"

#include "RequestRegistry.h"
#include "MessageIO.h"

#pragma comment(lib, "Ws2_32.lib")

namespace
{
    // Automatically releases the registry critical section.
    class RegistryLockGuard
    {
    public:
        explicit RegistryLockGuard(CRITICAL_SECTION& lock) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~RegistryLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        RegistryLockGuard(const RegistryLockGuard&) = delete;
        RegistryLockGuard& operator=(const RegistryLockGuard&) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };

    // Detects abandoned response delivery operations.
    class ActiveDeliveryGuard
    {
    public:
        ActiveDeliveryGuard(
            CRITICAL_SECTION& lock,
            uint64_t& activeId,
            int& fatalError
        ) noexcept
            : lock_(lock),
            activeId_(activeId),
            fatalError_(fatalError)
        {
        }

        ~ActiveDeliveryGuard() noexcept
        {
            if (requestId_ == 0)
            {
                return;
            }

            RegistryLockGuard guard(lock_);

            if (activeId_ == requestId_)
            {
                activeId_ = 0;

                if (fatalError_ == 0)
                {
                    fatalError_ = ERROR_INVALID_DATA;
                }
            }
        }

        ActiveDeliveryGuard(const ActiveDeliveryGuard&) = delete;
        ActiveDeliveryGuard& operator=(const ActiveDeliveryGuard&) = delete;

        // Called while the registry lock is held.
        void claim(uint64_t requestId) noexcept
        {
            requestId_ = requestId;
            activeId_ = requestId;
        }

    private:
        CRITICAL_SECTION& lock_;
        uint64_t& activeId_;
        int& fatalError_;

        uint64_t requestId_ = 0;
    };

    // Converts a terminal request state to a protocol status.
    bool resolveResponseStatus(
        RequestStatus requestStatus,
        ResponseStatus& responseStatus
    ) noexcept
    {
        switch (requestStatus)
        {
        case RequestStatus::COMPLETED:
            responseStatus = ResponseStatus::SUCCESS;
            return true;

        case RequestStatus::CANCELLED:
            responseStatus = ResponseStatus::CANCELLED;
            return true;

        default:
            return false;
        }
    }

    // Verifies that the selected terminal state did not change.
    bool matchesResponseStatus(
        RequestStatus requestStatus,
        ResponseStatus expected
    ) noexcept
    {
        ResponseStatus actual = ResponseStatus::SUCCESS;

        return resolveResponseStatus(requestStatus, actual) &&
            actual == expected;
    }

    // Validates the stored response payload.
    bool validResponseData(
        ResponseStatus status,
        const uint8_t* data,
        uint32_t size
    ) noexcept
    {
        if (status == ResponseStatus::CANCELLED)
        {
            return data == nullptr && size == 0;
        }

        return status == ResponseStatus::SUCCESS &&
            (size == 0 || data != nullptr);
    }
}

// Delivers one queued response using protected socket access.
ResponseDeliveryResult RequestRegistry::deliverNextResponse(
    DWORD waitTimeoutMs,
    uint32_t sendTimeoutMs
)
{
    ResponseDeliveryResult delivery;

    ActiveDeliveryGuard activeDelivery(
        lock_, activeResponseId_, fatalError_
    );

    // STEP 1: Validate sending configuration.
    if (sendTimeoutMs == 0 || sendTimeoutMs == INFINITE)
    {
        delivery.status = ResponseDeliveryStatus::Fatal;
        delivery.error = WSAEINVAL;

        return delivery;
    }

    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0 ||
            !registry_.isValid() ||
            semResponses_ == nullptr)
        {
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_ != 0
                ? fatalError_
                : WSAEINVAL;

            return delivery;
        }

        if (activeResponseId_ != 0)
        {
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = WSAEALREADY;

            return delivery;
        }
    }

    // STEP 2: Wait without holding shared locks.
    const DWORD waitResult = WaitForSingleObject(
        semResponses_, waitTimeoutMs
    );

    if (waitResult == WAIT_TIMEOUT)
    {
        return delivery;
    }

    if (waitResult != WAIT_OBJECT_0)
    {
        delivery.status = ResponseDeliveryStatus::Fatal;
        delivery.error = waitResult == WAIT_FAILED
            ? static_cast<int>(GetLastError())
            : ERROR_INVALID_DATA;

        return delivery;
    }

    // STEP 3: Transfer one queued response to active delivery.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0 || activeResponseId_ != 0)
        {
            if (!ReleaseSemaphore(semResponses_, 1, nullptr))
            {
                if (fatalError_ == 0)
                {
                    fatalError_ = static_cast<int>(GetLastError());
                }
            }

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_ != 0
                ? fatalError_
                : WSAEALREADY;

            return delivery;
        }

        if (!responseQueue_.dequeue(delivery.lbRequestId))
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest** found = registry_.find(delivery.lbRequestId);

        if (found == nullptr || *found == nullptr)
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        const StoredRequest& stored = **found;

        if (!resolveResponseStatus(
            stored.entry.status,
            delivery.responseStatus) ||
            stored.entry.responseSent ||
            stored.responseHandled ||
            stored.userSessionId == 0 ||
            !validResponseData(
                delivery.responseStatus,
                stored.resultData,
                stored.resultSize))
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        delivery.clientRequestId = stored.entry.clientRequestId;
        delivery.userSessionId = stored.userSessionId;

        // Publish active delivery before releasing the lock.
        activeDelivery.claim(delivery.lbRequestId);
    }

    // STEP 4: Protect the user session against socket closure.
    UserSessionGuard sessionGuard(
        selectUserSessionLock(delivery.userSessionId)
    );

    SOCKET userSocket = INVALID_SOCKET;

    ResponsePayload response;

    // STEP 5: Revalidate request metadata and prepare RESPONSE.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest** found = registry_.find(delivery.lbRequestId);

        if (found == nullptr || *found == nullptr)
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest& stored = **found;
        RequestEntry& entry = stored.entry;

        if (!matchesResponseStatus(
            entry.status, delivery.responseStatus) ||
            stored.userSessionId != delivery.userSessionId ||
            entry.responseSent ||
            stored.responseHandled ||
            activeResponseId_ != delivery.lbRequestId ||
            !validResponseData(
                delivery.responseStatus,
                stored.resultData,
                stored.resultSize))
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        // Finalize responses belonging to disconnected users.
        if (!entry.userConnected)
        {
            stored.responseHandled = true;
            activeResponseId_ = 0;

            delivery.status =
                ResponseDeliveryStatus::SkippedDisconnected;

            return delivery;
        }

        if (entry.userSocket == INVALID_SOCKET)
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        userSocket = entry.userSocket;

        response.clientRequestId = entry.clientRequestId;
        response.status = delivery.responseStatus;

        if (response.status == ResponseStatus::SUCCESS)
        {
            response.resultSize = stored.resultSize;
            response.result = stored.resultData;
        }
        else
        {
            // CANCELLED responses never contain result data.
            response.resultSize = 0;
            response.result = nullptr;
        }
    }

    // STEP 6: Send while holding only the user session lock.
    const int sendError = MessageIO::sendMessage(
        userSocket,
        response,
        delivery.bytesSent,
        sendTimeoutMs
    );

    if (sendError != 0)
    {
        delivery.status = ResponseDeliveryStatus::TransportFailed;
        delivery.error = sendError;

        // Never retry a partially transmitted TCP message.
        if (shutdown(userSocket, SD_BOTH) == SOCKET_ERROR)
        {
            delivery.shutdownError = WSAGetLastError();
        }

        RegistryLockGuard guard(lock_);

        markUserDisconnectedLocked(delivery.userSessionId);

        StoredRequest** found = registry_.find(delivery.lbRequestId);

        if (found == nullptr ||
            *found == nullptr ||
            !matchesResponseStatus(
                (*found)->entry.status,
                delivery.responseStatus) ||
            (*found)->userSessionId != delivery.userSessionId ||
            (*found)->responseHandled ||
            (*found)->entry.responseSent ||
            activeResponseId_ != delivery.lbRequestId)
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        // Finalize unsuccessful delivery without marking it sent.
        (*found)->responseHandled = true;
        activeResponseId_ = 0;

        if (delivery.shutdownError != 0 &&
            delivery.shutdownError != WSAENOTCONN)
        {
            fatalError_ = delivery.shutdownError;
            delivery.status = ResponseDeliveryStatus::Fatal;
        }

        // TUR remains responsible for closing the socket.
        return delivery;
    }

    // STEP 7: Commit successful response delivery.
    {
        RegistryLockGuard guard(lock_);

        StoredRequest** found = registry_.find(delivery.lbRequestId);

        if (found == nullptr || *found == nullptr)
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest& stored = **found;

        if (stored.userSessionId != delivery.userSessionId ||
            !matchesResponseStatus(
                stored.entry.status, delivery.responseStatus) ||
            stored.entry.responseSent ||
            stored.responseHandled ||
            activeResponseId_ != delivery.lbRequestId)
        {
            fatalError_ = ERROR_INVALID_DATA;
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        // Publish terminal response state atomically.
        stored.entry.responseSent = true;
        stored.responseHandled = true;

        activeResponseId_ = 0;
    }

    delivery.status = ResponseDeliveryStatus::Sent;

    return delivery;
}