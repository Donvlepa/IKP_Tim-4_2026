#pragma once

#include <winsock2.h>
#include <cstdint>
#include <cstddef>

#include "MessageIO.h"
#include "RequestProcessor.h"

// Contains an independently decoded user response.
struct ReceivedUserResponse
{
    uint64_t clientRequestId = 0;

    ResponseStatus status =
        ResponseStatus::SUCCESS;

    ProcessingSummary summary;

    uint32_t resultSize = 0;

    std::size_t bytesReceived = 0;
};

// Receives and validates responses from the Load Balancer.
// The socket is borrowed and must remain connected.
// The receiver belongs to one TCP connection.
class UserResponseReceiver
{
public:
    static constexpr uint32_t
        DEFAULT_RESPONSE_TIMEOUT_MS = 30000;

    explicit UserResponseReceiver(
        SOCKET socketHandle
    );

    UserResponseReceiver(
        const UserResponseReceiver&
    ) = delete;

    UserResponseReceiver& operator=(
        const UserResponseReceiver&
        ) = delete;

    UserResponseReceiver(
        UserResponseReceiver&&
    ) = delete;

    UserResponseReceiver& operator=(
        UserResponseReceiver&&
        ) = delete;

    // Receives one complete RESPONSE message.
    //
    // Returns zero for SUCCESS or CANCELLED.
    // Returns an error code on reception failure.
    //
    // The output remains unchanged on failure.
    // After a reception error, the caller must
    // disconnect and discard this receiver.
    int receive(
        uint64_t expectedClientRequestId,
        ReceivedUserResponse& response,
        uint32_t timeoutMs =
        DEFAULT_RESPONSE_TIMEOUT_MS
    );

private:
    SOCKET socket_;

    MessageReceiver receiver_;

    // Validates and decodes the current message.
    int decodeResponse(
        uint64_t expectedClientRequestId,
        ReceivedUserResponse& response
    );

    // Waits for the socket to become readable.
    int waitForReadableSocket(
        uint32_t timeoutMs
    );
};