
#include "pch.h"

#include "AssignmentSender.h"
#include "MessageIO.h"
#include "Constants.h"

#pragma comment(lib, "Ws2_32.lib")

namespace
{
    // Validates an ASSIGN payload before network access.
    bool isValidAssignment(
        const AssignPayload& payload,
        uint64_t expectedRequestId
    ) noexcept
    {
        if (payload.lbRequestId == 0 ||
            payload.lbRequestId != expectedRequestId ||
            payload.attemptId == 0)
        {
            return false;
        }

        if (payload.priority != Priority::HIGH &&
            payload.priority != Priority::MEDIUM &&
            payload.priority != Priority::LOW)
        {
            return false;
        }

        if (payload.dataSize >
            Constants::MAX_REQUEST_DATA_SIZE)
        {
            return false;
        }

        if (payload.dataSize > 0 &&
            payload.data == nullptr)
        {
            return false;
        }

        return true;
    }
}

// Acquires protected access to a reserved worker.
int AssignmentSender::acquire(
    WorkerRegistry& registry,
    const WorkerReservation& reservation
) noexcept
{
    if (lease_.isActive())
    {
        return WSAEALREADY;
    }

    const int result =
        registry.acquireSendLease(
            reservation,
            lease_
        );

    if (result != 0)
    {
        return result;
    }

    reservation_ = reservation;

    attempted_ = false;

    return 0;
}

// Sends one ASSIGN message through the protected socket.
AssignmentSendResult AssignmentSender::send(
    const AssignPayload& payload,
    uint32_t timeoutMs
)
{
    AssignmentSendResult result;

    // STEP 1: Verify protected socket access.
    if (!lease_.isActive())
    {
        result.error = WSAENOTSOCK;

        return result;
    }

    // STEP 2: Prevent repeated sends within the same lease.
    if (attempted_)
    {
        result.error = WSAEALREADY;

        return result;
    }

    // STEP 3: Validate the payload and request identity.
    if (timeoutMs == 0 ||
        !isValidAssignment(
            payload,
            reservation_.requestId))
    {
        result.error = WSAEINVAL;

        return result;
    }

    // STEP 4: Record the beginning of the send attempt.
    attempted_ = true;

    const SOCKET socketHandle =
        lease_.getSocket();

    // STEP 5: Serialize and send the complete message.
    result.error =
        MessageIO::sendMessage(
            socketHandle,
            payload,
            result.bytesSent,
            timeoutMs
        );

    if (result.error == 0)
    {
        return result;
    }

    // STEP 6: Prevent reuse of a failed TCP stream.
    // A partial message cannot safely be retransmitted
    // as a complete message through the same connection.
    result.transportFailed = true;

    // Disable communication while the socket is protected.
    // The TWR thread remains responsible for closing it.
    if (shutdown(
        socketHandle,
        SD_BOTH
    ) == SOCKET_ERROR)
    {
        result.shutdownError =
            WSAGetLastError();
    }

    return result;
}

// Checks protected socket access.
bool AssignmentSender::isActive() const noexcept
{
    return lease_.isActive();
}

// Releases protected access to the worker socket.
void AssignmentSender::release() noexcept
{
    lease_.release();

    reservation_ = WorkerReservation{};

    attempted_ = false;
}
