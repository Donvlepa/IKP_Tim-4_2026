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

        RegistryLockGuard(const RegistryLockGuard&) = delete;
        RegistryLockGuard& operator=(
            const RegistryLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };

    // Detects an abandoned response delivery operation.
    // Also protects the registry during exception unwinding.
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

            // Normal terminal outcomes clear the active ID.
            // Any abandoned delivery is a fatal internal error.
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
        ActiveDeliveryGuard& operator=(
            const ActiveDeliveryGuard&
            ) = delete;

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
}

// Delivers one queued response using protected socket access.
ResponseDeliveryResult RequestRegistry::deliverNextResponse(
    DWORD waitTimeoutMs,
    uint32_t sendTimeoutMs
)
{
    ResponseDeliveryResult delivery;

    ActiveDeliveryGuard activeDelivery(
        lock_,
        activeResponseId_,
        fatalError_
    );

    // STEP 1: Validate sending configuration.
    if (sendTimeoutMs == 0 ||
        sendTimeoutMs == INFINITE)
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

            delivery.error =
                fatalError_ != 0
                ? fatalError_
                : WSAEINVAL;

            return delivery;
        }

        // Only one response delivery may be active.
        if (activeResponseId_ != 0)
        {
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = WSAEALREADY;

            return delivery;
        }
    }

    // STEP 2: Wait for an available response.
    // No registry or session lock is held here.
    const DWORD waitResult =
        WaitForSingleObject(
            semResponses_,
            waitTimeoutMs
        );

    if (waitResult == WAIT_TIMEOUT)
    {
        return delivery;
    }

    if (waitResult != WAIT_OBJECT_0)
    {
        delivery.status = ResponseDeliveryStatus::Fatal;

        delivery.error =
            waitResult == WAIT_FAILED
            ? static_cast<int>(GetLastError())
            : ERROR_INVALID_DATA;

        return delivery;
    }

    // STEP 3: Transfer one queued response to active delivery.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0 ||
            activeResponseId_ != 0)
        {
            if (!ReleaseSemaphore(
                semResponses_,
                1,
                nullptr))
            {
                if (fatalError_ == 0)
                {
                    fatalError_ =
                        static_cast<int>(GetLastError());
                }
            }

            delivery.status = ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_ != 0
                ? fatalError_
                : WSAEALREADY;

            return delivery;
        }

        if (!responseQueue_.dequeue(
            delivery.lbRequestId))
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest** found =
            registry_.find(delivery.lbRequestId);

        if (found == nullptr ||
            *found == nullptr)
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        const StoredRequest& stored = **found;

        if (stored.entry.status != RequestStatus::COMPLETED ||
            stored.entry.responseSent ||
            stored.responseHandled ||
            stored.userSessionId == 0)
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        delivery.clientRequestId =
            stored.entry.clientRequestId;

        delivery.userSessionId =
            stored.userSessionId;

        // Publish active delivery before releasing the lock.
        // Draining must not mistake an empty queue for
        // successful delivery of all responses.
        activeDelivery.claim(delivery.lbRequestId);
    }

    // STEP 4: Protect the user session against socket closure.
    UserSessionGuard sessionGuard(
        selectUserSessionLock(
            delivery.userSessionId
        )
    );

    SOCKET userSocket = INVALID_SOCKET;

    ResponsePayload response;

    // STEP 5: Revalidate request metadata.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest** found =
            registry_.find(delivery.lbRequestId);

        if (found == nullptr ||
            *found == nullptr)
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest& stored = **found;

        RequestEntry& entry = stored.entry;

        if (entry.status != RequestStatus::COMPLETED ||
            stored.userSessionId != delivery.userSessionId ||
            entry.responseSent ||
            stored.responseHandled ||
            activeResponseId_ != delivery.lbRequestId)
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        // Do not send to a disconnected user.
        if (!entry.userConnected)
        {
            stored.responseHandled = true;

            activeResponseId_ = 0;

            delivery.status =
                ResponseDeliveryStatus::SkippedDisconnected;

            return delivery;
        }

        if (entry.userSocket == INVALID_SOCKET ||
            (stored.resultSize > 0 &&
                stored.resultData == nullptr))
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        userSocket = entry.userSocket;

        response.clientRequestId = entry.clientRequestId;
        response.status = ResponseStatus::SUCCESS;

        response.resultSize = stored.resultSize;
        response.result = stored.resultData;
    }

    // STEP 6: Send while holding only the user session lock.
    const int sendError =
        MessageIO::sendMessage(
            userSocket,
            response,
            delivery.bytesSent,
            sendTimeoutMs
        );

    if (sendError != 0)
    {
        delivery.status =
            ResponseDeliveryStatus::TransportFailed;

        delivery.error = sendError;

        // A partially transmitted message must never be retried.
        if (shutdown(
            userSocket,
            SD_BOTH
        ) == SOCKET_ERROR)
        {
            delivery.shutdownError =
                WSAGetLastError();
        }

        RegistryLockGuard guard(lock_);

        // The user session lock remains held.
        markUserDisconnectedLocked(
            delivery.userSessionId
        );

        StoredRequest** found =
            registry_.find(delivery.lbRequestId);

        if (found == nullptr ||
            *found == nullptr ||
            (*found)->entry.status != RequestStatus::COMPLETED ||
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

        // Record the terminal unsuccessful delivery.
        (*found)->responseHandled = true;

        activeResponseId_ = 0;

        if (delivery.shutdownError != 0 &&
            delivery.shutdownError != WSAENOTCONN)
        {
            fatalError_ = delivery.shutdownError;

            delivery.status = ResponseDeliveryStatus::Fatal;
        }

        // TUR remains the actual socket owner.
        return delivery;
    }

    // STEP 7: Commit successful response delivery.
    {
        RegistryLockGuard guard(lock_);

        StoredRequest** found =
            registry_.find(delivery.lbRequestId);

        if (found == nullptr ||
            *found == nullptr)
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        StoredRequest& stored = **found;

        if (stored.userSessionId != delivery.userSessionId ||
            stored.entry.status != RequestStatus::COMPLETED ||
            stored.entry.responseSent ||
            stored.responseHandled ||
            activeResponseId_ != delivery.lbRequestId)
        {
            fatalError_ = ERROR_INVALID_DATA;

            delivery.status = ResponseDeliveryStatus::Fatal;
            delivery.error = fatalError_;

            return delivery;
        }

        // Publish all terminal delivery state atomically.
        stored.entry.responseSent = true;

        stored.responseHandled = true;

        activeResponseId_ = 0;
    }

    delivery.status = ResponseDeliveryStatus::Sent;

    return delivery;
}