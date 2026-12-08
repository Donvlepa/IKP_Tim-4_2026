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

// Delivers one queued response using protected socket access.
ResponseDeliveryResult RequestRegistry::deliverNextResponse(
    DWORD waitTimeoutMs,
    uint32_t sendTimeoutMs
)
{
    ResponseDeliveryResult delivery;

    // STEP 1: Validate the sending timeout.
    if (sendTimeoutMs == 0 ||
        sendTimeoutMs == INFINITE)
    {
        delivery.status =
            ResponseDeliveryStatus::Fatal;

        delivery.error =
            WSAEINVAL;

        return delivery;
    }

    {
        RegistryLockGuard guard(lock_);

        // Validate registry health before waiting.
        if (fatalError_ != 0 ||
            !registry_.isValid() ||
            semResponses_ == nullptr)
        {
            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_ != 0
                ? fatalError_
                : WSAEINVAL;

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
        delivery.status =
            ResponseDeliveryStatus::Fatal;

        delivery.error =
            waitResult == WAIT_FAILED
            ? static_cast<int>(
                GetLastError()
                )
            : ERROR_INVALID_DATA;

        return delivery;
    }

    // STEP 3: Remove exactly one response queue item.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            ReleaseSemaphore(
                semResponses_,
                1,
                nullptr
            );

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        if (!responseQueue_.dequeue(
            delivery.lbRequestId))
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        StoredRequest** found =
            registry_.find(
                delivery.lbRequestId
            );

        if (found == nullptr ||
            *found == nullptr)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        const StoredRequest& stored =
            **found;

        if (stored.entry.status !=
            RequestStatus::COMPLETED ||

            stored.entry.responseSent ||

            stored.userSessionId == 0)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        delivery.clientRequestId =
            stored.entry.clientRequestId;

        delivery.userSessionId =
            stored.userSessionId;
    }

    // STEP 4: Protect the user session.
    // Always acquire the session lock before the registry lock.
    UserSessionGuard sessionGuard(
        selectUserSessionLock(
            delivery.userSessionId
        )
    );

    SOCKET userSocket = INVALID_SOCKET;

    ResponsePayload response;

    // STEP 5: Revalidate the request after acquiring
    // the user session lock.
    {
        RegistryLockGuard guard(lock_);

        if (fatalError_ != 0)
        {
            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        StoredRequest** found =
            registry_.find(
                delivery.lbRequestId
            );

        if (found == nullptr ||
            *found == nullptr)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        const StoredRequest& stored =
            **found;

        const RequestEntry& entry =
            stored.entry;

        if (entry.status !=
            RequestStatus::COMPLETED ||

            stored.userSessionId !=
            delivery.userSessionId ||

            entry.responseSent)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        // Do not use a socket from a disconnected session.
        if (!entry.userConnected)
        {
            delivery.status =
                ResponseDeliveryStatus::SkippedDisconnected;

            return delivery;
        }

        if (entry.userSocket == INVALID_SOCKET ||
            (stored.resultSize > 0 &&
                stored.resultData == nullptr))
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        userSocket =
            entry.userSocket;

        // Restore the original client-side identifier.
        response.clientRequestId =
            entry.clientRequestId;

        response.status =
            ResponseStatus::SUCCESS;

        response.resultSize =
            stored.resultSize;

        // Completed results remain immutable and owned
        // by the registry until all threads have stopped.
        response.result =
            stored.resultData;
    }

    // STEP 6: Send RESPONSE while holding only the session lock.
    // TUR cannot close this session until the send finishes.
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

        delivery.error =
            sendError;

        // Never retry a partially transmitted TCP message.
        // Invalidate the connection without closing its handle.
        if (shutdown(
            userSocket,
            SD_BOTH
        ) == SOCKET_ERROR)
        {
            delivery.shutdownError =
                WSAGetLastError();
        }

        RegistryLockGuard guard(lock_);

        // The session lock is still held.
        markUserDisconnectedLocked(
            delivery.userSessionId
        );

        // If the connection cannot be invalidated,
        // stop further processing of this stream.
        if (delivery.shutdownError != 0 &&
            delivery.shutdownError != WSAENOTCONN)
        {
            fatalError_ =
                delivery.shutdownError;

            delivery.status =
                ResponseDeliveryStatus::Fatal;
        }

        // TUR remains responsible for closesocket().
        return delivery;
    }

    // STEP 7: Record successful transmission.
    {
        RegistryLockGuard guard(lock_);

        StoredRequest** found =
            registry_.find(
                delivery.lbRequestId
            );

        if (found == nullptr ||
            *found == nullptr)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        StoredRequest& stored =
            **found;

        if (stored.userSessionId !=
            delivery.userSessionId ||

            stored.entry.status !=
            RequestStatus::COMPLETED ||

            stored.entry.responseSent)
        {
            fatalError_ =
                ERROR_INVALID_DATA;

            delivery.status =
                ResponseDeliveryStatus::Fatal;

            delivery.error =
                fatalError_;

            return delivery;
        }

        // Set only after the complete message was sent.
        stored.entry.responseSent = true;
    }

    delivery.status =
        ResponseDeliveryStatus::Sent;

    return delivery;
}