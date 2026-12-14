#include "pch.h"

#include <winsock2.h>
#include <Windows.h>

#include "UserResponseReceiver.h"
#include "PayloadCodec.h"
#include "Constants.h"

#pragma comment(lib, "Ws2_32.lib")

// Initializes a response receiver for one connection.
UserResponseReceiver::UserResponseReceiver(
    SOCKET socketHandle
)
    : socket_(socketHandle)
{
}

// Waits for incoming socket data without busy waiting.
int UserResponseReceiver::waitForReadableSocket(
    uint32_t timeoutMs
)
{
    fd_set readSet;

    FD_ZERO(&readSet);

    FD_SET(
        socket_,
        &readSet
    );

    timeval timeout = {};

    timeout.tv_sec =
        static_cast<long>(
            timeoutMs / 1000
            );

    timeout.tv_usec =
        static_cast<long>(
            (timeoutMs % 1000) * 1000
            );

    const int result =
        select(
            0,
            &readSet,
            nullptr,
            nullptr,
            &timeout
        );

    if (result == SOCKET_ERROR)
    {
        return WSAGetLastError();
    }

    if (result == 0)
    {
        return WSAETIMEDOUT;
    }

    if (!FD_ISSET(
        socket_,
        &readSet))
    {
        return ERROR_INVALID_DATA;
    }

    return 0;
}

// Receives a complete response with a bounded timeout.
int UserResponseReceiver::receive(
    uint64_t expectedClientRequestId,
    ReceivedUserResponse& response,
    uint32_t timeoutMs
)
{
    // STEP 1: Validate the socket and timeout.
    if (socket_ == INVALID_SOCKET)
    {
        return WSAENOTSOCK;
    }

    if (timeoutMs == 0 ||
        timeoutMs == INFINITE)
    {
        return WSAEINVAL;
    }

    const uint64_t started =
        GetTickCount64();

    // STEP 2: Receive a complete protocol message.
    while (true)
    {
        const uint64_t elapsed =
            GetTickCount64() - started;

        if (elapsed >= timeoutMs)
        {
            return WSAETIMEDOUT;
        }

        int socketError = 0;

        const ReceiveStatus status =
            receiver_.receive(
                socket_,
                socketError
            );

        switch (status)
        {
        case ReceiveStatus::MessageReady:

            return decodeResponse(
                expectedClientRequestId,
                response
            );

        case ReceiveStatus::WouldBlock:
        {
            // Maintain one timeout across all
            // fragmented response receptions.
            const uint64_t currentElapsed =
                GetTickCount64() - started;

            if (currentElapsed >= timeoutMs)
            {
                return WSAETIMEDOUT;
            }

            const uint32_t remainingTimeout =
                timeoutMs -
                static_cast<uint32_t>(
                    currentElapsed
                    );

            const int waitError =
                waitForReadableSocket(
                    remainingTimeout
                );

            if (waitError != 0)
            {
                return waitError;
            }

            break;
        }

        case ReceiveStatus::ConnectionClosed:

            return WSAECONNRESET;

        case ReceiveStatus::IncompleteMessage:

            return ERROR_INVALID_DATA;

        case ReceiveStatus::InvalidMessage:

            return ERROR_INVALID_DATA;

        case ReceiveStatus::SocketError:

            return socketError != 0
                ? socketError
                : ERROR_INVALID_DATA;

        default:

            return ERROR_INVALID_DATA;
        }
    }
}

// Validates and decodes the current RESPONSE message.
int UserResponseReceiver::decodeResponse(
    uint64_t expectedClientRequestId,
    ReceivedUserResponse& response
)
{
    // STEP 1: Read the complete message.
    MessageHeader header = {};

    const uint8_t* payload = nullptr;

    if (!receiver_.getMessage(
        header,
        payload))
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 2: Validate the message type and version.
    if (header.type !=
        MessageType::RESPONSE ||

        header.version !=
        Constants::PROTOCOL_VERSION)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 3: Decode the RESPONSE payload.
    ResponsePayload decoded;

    if (!PayloadCodec::deserializeResponse(
        payload,
        header.length,
        decoded))
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 4: Match the original client request ID.
    if (decoded.clientRequestId !=
        expectedClientRequestId)
    {
        return ERROR_INVALID_DATA;
    }

    ReceivedUserResponse prepared;

    prepared.clientRequestId =
        decoded.clientRequestId;

    prepared.status =
        decoded.status;

    prepared.resultSize =
        decoded.resultSize;

    prepared.bytesReceived =
        Constants::HEADER_SIZE +
        static_cast<std::size_t>(
            header.length
            );

    // STEP 5: Validate the response outcome.
    switch (decoded.status)
    {
    case ResponseStatus::SUCCESS:

        // Successful responses contain a valid
        // application-specific processing summary.
        if (!RequestProcessor::decodeSummary(
            decoded.result,
            decoded.resultSize,
            prepared.summary))
        {
            return ERROR_INVALID_DATA;
        }

        break;

    case ResponseStatus::CANCELLED:

        // A cancelled request has no processing result.
        if (decoded.resultSize != 0)
        {
            return ERROR_INVALID_DATA;
        }

        break;

    default:

        return ERROR_INVALID_DATA;
    }

    // STEP 6: Consume the validated message.
    // Any pending TCP bytes remain available.
    if (!receiver_.consumeMessage())
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 7: Publish the independently decoded response.
    response = prepared;

    return 0;
}