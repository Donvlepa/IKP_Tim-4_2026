#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>
#include <cstdint>

#include "UserResponseReceiver.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "SendUtils.h"
#include "PayloadCodec.h"
#include "Protocol.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr uint32_t TEST_TIMEOUT_MS = 5000;

    constexpr uint64_t CLIENT_REQUEST_ID = 123;

    constexpr uint8_t SUMMARY_DATA[] =
    {
        0, 0, 0, 5,
        0, 0, 0, 150,
        10,
        50
    };

    constexpr std::size_t RESPONSE_SIZE =
        Constants::HEADER_SIZE +
        Constants::RESPONSE_FIXED_SIZE +
        sizeof(SUMMARY_DATA);

    void check(
        bool condition,
        const char* message)
    {
        if (!condition)
        {
            std::cerr
                << "[FAIL] "
                << message << "\n";

            std::abort();
        }
    }

    void checkResult(
        int result,
        const char* message)
    {
        if (result != 0)
        {
            std::cerr
                << "[FAIL] "
                << message
                << " | Error: "
                << result << "\n";

            std::abort();
        }
    }

    // Owns a loopback TCP connection.
    struct TcpPair
    {
        SOCKET listener = INVALID_SOCKET;

        SOCKET client = INVALID_SOCKET;

        SOCKET server = INVALID_SOCKET;

        TcpPair()
        {
            checkResult(
                SocketUtils::createTcpSocket(
                    listener),
                "Listener creation failed"
            );

            checkResult(
                SocketUtils::bindSocket(
                    listener,
                    "127.0.0.1",
                    0),
                "Listener binding failed"
            );

            checkResult(
                SocketUtils::listenSocket(
                    listener),
                "Listener startup failed"
            );

            uint16_t port = 0;

            checkResult(
                SocketUtils::getLocalPort(
                    listener,
                    port),
                "Listener port retrieval failed"
            );

            checkResult(
                SocketUtils::createTcpSocket(
                    client),
                "Client creation failed"
            );

            checkResult(
                SocketUtils::connectSocket(
                    client,
                    "127.0.0.1",
                    port),
                "Client connection failed"
            );

            checkResult(
                SocketUtils::acceptSocket(
                    listener,
                    server),
                "Connection acceptance failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(
                    client,
                    true),
                "Client non-blocking setup failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(
                    server,
                    true),
                "Server non-blocking setup failed"
            );

            checkResult(
                SocketUtils::closeSocket(
                    listener),
                "Listener cleanup failed"
            );
        }

        ~TcpPair()
        {
            SocketUtils::closeSocket(server);

            SocketUtils::closeSocket(client);

            SocketUtils::closeSocket(listener);
        }

        TcpPair(const TcpPair&) = delete;

        TcpPair& operator=(
            const TcpPair&
            ) = delete;
    };

    // Creates a valid successful response payload.
    ResponsePayload makeResponse(
        uint64_t clientRequestId =
        CLIENT_REQUEST_ID)
    {
        ResponsePayload response;

        response.clientRequestId =
            clientRequestId;

        response.status =
            ResponseStatus::SUCCESS;

        response.result =
            SUMMARY_DATA;

        response.resultSize =
            static_cast<uint32_t>(
                sizeof(SUMMARY_DATA)
                );

        return response;
    }

    template<typename Payload>
    void sendChecked(
        SOCKET socketHandle,
        const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                socketHandle,
                payload,
                bytesSent,
                TEST_TIMEOUT_MS),
            "Message sending failed"
        );

        check(
            bytesSent > 0,
            "No message bytes were sent"
        );
    }

    void sendRaw(
        SOCKET socketHandle,
        const uint8_t* data,
        std::size_t size)
    {
        std::size_t bytesSent = 0;

        checkResult(
            SendUtils::sendAll(
                socketHandle,
                data,
                size,
                bytesSent,
                TEST_TIMEOUT_MS),
            "Raw message sending failed"
        );

        check(
            bytesSent == size,
            "Incomplete raw message transmission"
        );
    }

    void encodeResponse(
        uint8_t* output,
        std::size_t capacity,
        uint64_t clientRequestId)
    {
        check(
            capacity >= RESPONSE_SIZE,
            "Response output buffer is too small"
        );

        const ResponsePayload response =
            makeResponse(
                clientRequestId
            );

        std::size_t payloadSize = 0;

        check(
            PayloadCodec::serializeResponse(
                response,
                output + Constants::HEADER_SIZE,
                capacity - Constants::HEADER_SIZE,
                payloadSize),
            "Response serialization failed"
        );

        MessageHeader header;

        header.type =
            MessageType::RESPONSE;

        header.version =
            Constants::PROTOCOL_VERSION;

        header.length =
            static_cast<uint32_t>(
                payloadSize
                );

        check(
            Protocol::serializeHeader(
                header,
                output,
                capacity),
            "Response header serialization failed"
        );

        check(
            Constants::HEADER_SIZE +
            payloadSize == RESPONSE_SIZE,
            "Incorrect serialized response size"
        );
    }

    void checkSuccessfulResponse(
        const ReceivedUserResponse& response,
        uint64_t expectedId)
    {
        check(
            response.clientRequestId ==
            expectedId &&

            response.status ==
            ResponseStatus::SUCCESS &&

            response.resultSize ==
            sizeof(SUMMARY_DATA) &&

            response.bytesReceived ==
            RESPONSE_SIZE,
            "Incorrect successful response metadata"
        );

        check(
            response.summary.sampleCount == 5 &&
            response.summary.sum == 150 &&
            response.summary.minimum == 10 &&
            response.summary.maximum == 50,
            "Incorrect processing summary"
        );
    }

    ReceivedUserResponse makeSentinel()
    {
        ReceivedUserResponse response;

        response.clientRequestId = 999;

        response.status =
            ResponseStatus::CANCELLED;

        response.resultSize = 77;

        response.bytesReceived = 88;

        response.summary.sampleCount = 44;
        response.summary.sum = 55;
        response.summary.minimum = 1;
        response.summary.maximum = 2;

        return response;
    }

    void checkUnchanged(
        const ReceivedUserResponse& response)
    {
        check(
            response.clientRequestId == 999 &&

            response.status ==
            ResponseStatus::CANCELLED &&

            response.resultSize == 77 &&
            response.bytesReceived == 88 &&

            response.summary.sampleCount == 44 &&
            response.summary.sum == 55 &&
            response.summary.minimum == 1 &&
            response.summary.maximum == 2,
            "Response output changed after failure"
        );
    }

    void testSuccessfulResponse()
    {
        TcpPair connection;

        sendChecked(
            connection.server,
            makeResponse()
        );

        UserResponseReceiver receiver(
            connection.client
        );

        ReceivedUserResponse response;

        checkResult(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TEST_TIMEOUT_MS),
            "Successful response reception failed"
        );

        checkSuccessfulResponse(
            response,
            CLIENT_REQUEST_ID
        );

        std::cout
            << "       Client request ID: "
            << response.clientRequestId << "\n"

            << "       RESPONSE bytes: "
            << response.bytesReceived << "\n"

            << "       Samples: "
            << response.summary.sampleCount << "\n"

            << "       Sum: "
            << response.summary.sum << "\n"

            << "       Minimum: "
            << static_cast<unsigned int>(
                response.summary.minimum
                )
            << "\n"

            << "       Maximum: "
            << static_cast<unsigned int>(
                response.summary.maximum
                )
            << "\n";

        std::cout
            << "[PASS] Successful user response test\n";
    }

    void testCancelledResponse()
    {
        TcpPair connection;

        ResponsePayload cancelled;

        cancelled.clientRequestId =
            CLIENT_REQUEST_ID;

        cancelled.status =
            ResponseStatus::CANCELLED;

        sendChecked(
            connection.server,
            cancelled
        );

        UserResponseReceiver receiver(
            connection.client
        );

        ReceivedUserResponse response =
            makeSentinel();

        checkResult(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TEST_TIMEOUT_MS),
            "Cancelled response reception failed"
        );

        check(
            response.clientRequestId ==
            CLIENT_REQUEST_ID &&

            response.status ==
            ResponseStatus::CANCELLED &&

            response.resultSize == 0 &&

            response.bytesReceived ==
            Constants::HEADER_SIZE +
            Constants::RESPONSE_FIXED_SIZE &&

            response.summary.sampleCount == 0 &&
            response.summary.sum == 0 &&
            response.summary.minimum == 0 &&
            response.summary.maximum == 0,
            "Incorrect cancelled response"
        );

        std::cout
            << "       CANCELLED RESPONSE bytes: "
            << response.bytesReceived
            << "\n";

        std::cout
            << "[PASS] Cancelled user response test\n";
    }

    void testBufferedResponses()
    {
        TcpPair connection;

        uint8_t buffer[
            2 * RESPONSE_SIZE
        ] = {};

            encodeResponse(
                buffer,
                RESPONSE_SIZE,
                100
            );

            encodeResponse(
                buffer + RESPONSE_SIZE,
                RESPONSE_SIZE,
                101
            );

            // Send both frames in the same TCP stream.
            sendRaw(
                connection.server,
                buffer,
                sizeof(buffer)
            );

            UserResponseReceiver receiver(
                connection.client
            );

            ReceivedUserResponse first;

            ReceivedUserResponse second;

            checkResult(
                receiver.receive(
                    100,
                    first,
                    TEST_TIMEOUT_MS),
                "First buffered response failed"
            );

            checkResult(
                receiver.receive(
                    101,
                    second,
                    TEST_TIMEOUT_MS),
                "Second buffered response failed"
            );

            checkSuccessfulResponse(
                first,
                100
            );

            checkSuccessfulResponse(
                second,
                101
            );

            std::cout
                << "[PASS] Buffered user responses test\n";
    }

    struct FragmentContext
    {
        SOCKET socketHandle =
            INVALID_SOCKET;

        const uint8_t* data =
            nullptr;

        std::size_t size = 0;

        int error = 0;

        std::size_t bytesSent = 0;
    };

    unsigned __stdcall fragmentSender(
        void* parameter)
    {
        FragmentContext* context =
            static_cast<FragmentContext*>(
                parameter
                );

        // Delay the remaining message fragments.
        Sleep(30);

        context->error =
            SendUtils::sendAll(
                context->socketHandle,
                context->data,
                context->size,
                context->bytesSent,
                TEST_TIMEOUT_MS
            );

        return context->error == 0
            ? 0
            : 1;
    }

    void testFragmentedResponse()
    {
        TcpPair connection;

        uint8_t buffer[
            RESPONSE_SIZE
        ] = {};

            encodeResponse(
                buffer,
                sizeof(buffer),
                CLIENT_REQUEST_ID
            );

            constexpr std::size_t FIRST_PART = 3;

            sendRaw(
                connection.server,
                buffer,
                FIRST_PART
            );

            FragmentContext context;

            context.socketHandle =
                connection.server;

            context.data =
                buffer + FIRST_PART;

            context.size =
                RESPONSE_SIZE - FIRST_PART;

            HANDLE thread =
                reinterpret_cast<HANDLE>(
                    _beginthreadex(
                        nullptr,
                        0,
                        fragmentSender,
                        &context,
                        0,
                        nullptr
                    )
                    );

            check(
                thread != nullptr,
                "Fragment sender creation failed"
            );

            UserResponseReceiver receiver(
                connection.client
            );

            ReceivedUserResponse response;

            const int result =
                receiver.receive(
                    CLIENT_REQUEST_ID,
                    response,
                    TEST_TIMEOUT_MS
                );

            check(
                WaitForSingleObject(
                    thread,
                    TEST_TIMEOUT_MS
                ) == WAIT_OBJECT_0,
                "Fragment sender join failed"
            );

            check(
                CloseHandle(thread) != FALSE,
                "Fragment sender cleanup failed"
            );

            checkResult(
                context.error,
                "Fragment sending failed"
            );

            check(
                context.bytesSent == context.size,
                "Incorrect fragment transmission size"
            );

            checkResult(
                result,
                "Fragmented response reception failed"
            );

            checkSuccessfulResponse(
                response,
                CLIENT_REQUEST_ID
            );

            std::cout
                << "[PASS] Fragmented user response test\n";
    }

    void testMismatchedRequestId()
    {
        TcpPair connection;

        sendChecked(
            connection.server,
            makeResponse(
                CLIENT_REQUEST_ID + 1
            )
        );

        UserResponseReceiver receiver(
            connection.client
        );

        ReceivedUserResponse response =
            makeSentinel();

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TEST_TIMEOUT_MS
            ) == ERROR_INVALID_DATA,
            "Mismatched client request ID accepted"
        );

        checkUnchanged(response);

        std::cout
            << "[PASS] Mismatched response request ID test\n";
    }

    void testUnexpectedMessage()
    {
        TcpPair connection;

        HeartbeatPayload heartbeat;

        sendChecked(
            connection.server,
            heartbeat
        );

        UserResponseReceiver receiver(
            connection.client
        );

        ReceivedUserResponse response =
            makeSentinel();

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TEST_TIMEOUT_MS
            ) == ERROR_INVALID_DATA,
            "Unexpected message type accepted"
        );

        checkUnchanged(response);

        std::cout
            << "[PASS] Unexpected user message rejection test\n";
    }

    void testInvalidSummary()
    {
        // Reject an invalid result size.
        {
            TcpPair connection;

            const uint8_t invalidData[] =
            {
                10, 20, 30
            };

            ResponsePayload response =
                makeResponse();

            response.result =
                invalidData;

            response.resultSize =
                sizeof(invalidData);

            sendChecked(
                connection.server,
                response
            );

            UserResponseReceiver receiver(
                connection.client
            );

            ReceivedUserResponse output =
                makeSentinel();

            check(
                receiver.receive(
                    CLIENT_REQUEST_ID,
                    output,
                    TEST_TIMEOUT_MS
                ) == ERROR_INVALID_DATA,
                "Incorrect result size accepted"
            );

            checkUnchanged(output);
        }

        // Reject an invalid processing summary.
        {
            TcpPair connection;

            const uint8_t invalidSummary[] =
            {
                0, 0, 0, 5,
                0, 0, 0, 150,
                50,
                10
            };

            ResponsePayload response =
                makeResponse();

            response.result =
                invalidSummary;

            response.resultSize =
                sizeof(invalidSummary);

            sendChecked(
                connection.server,
                response
            );

            UserResponseReceiver receiver(
                connection.client
            );

            ReceivedUserResponse output =
                makeSentinel();

            check(
                receiver.receive(
                    CLIENT_REQUEST_ID,
                    output,
                    TEST_TIMEOUT_MS
                ) == ERROR_INVALID_DATA,
                "Invalid processing summary accepted"
            );

            checkUnchanged(output);
        }

        std::cout
            << "[PASS] Invalid user response summary test\n";
    }

    void testResponseTimeout()
    {
        TcpPair connection;

        UserResponseReceiver receiver(
            connection.client
        );

        ReceivedUserResponse response =
            makeSentinel();

        constexpr uint32_t TIMEOUT_MS = 100;

        const uint64_t started =
            GetTickCount64();

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TIMEOUT_MS
            ) == WSAETIMEDOUT,
            "Missing response did not time out"
        );

        const uint64_t elapsed =
            GetTickCount64() - started;

        checkUnchanged(response);

        std::cout
            << "       Response wait: "
            << elapsed
            << " ms\n";

        std::cout
            << "[PASS] User response timeout test\n";
    }

    void testPartialResponseTimeout()
    {
        TcpPair connection;

        uint8_t buffer[
            RESPONSE_SIZE
        ] = {};

            encodeResponse(
                buffer,
                sizeof(buffer),
                CLIENT_REQUEST_ID
            );

            // Send only a part of the complete message.
            sendRaw(
                connection.server,
                buffer,
                3
            );

            UserResponseReceiver receiver(
                connection.client
            );

            ReceivedUserResponse response =
                makeSentinel();

            check(
                receiver.receive(
                    CLIENT_REQUEST_ID,
                    response,
                    100
                ) == WSAETIMEDOUT,
                "Partial response did not time out"
            );

            checkUnchanged(response);

            std::cout
                << "[PASS] Partial user response timeout test\n";
    }

    void testPeerDisconnection()
    {
        TcpPair connection;

        check(
            shutdown(
                connection.server,
                SD_SEND
            ) == 0,
            "Server send shutdown failed"
        );

        UserResponseReceiver receiver(
            connection.client
        );

        ReceivedUserResponse response =
            makeSentinel();

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TEST_TIMEOUT_MS
            ) == WSAECONNRESET,
            "Peer disconnection was not detected"
        );

        checkUnchanged(response);

        std::cout
            << "[PASS] User response peer disconnection test\n";
    }

    void testIncompleteResponseOnClosure()
    {
        TcpPair connection;

        uint8_t buffer[
            RESPONSE_SIZE
        ] = {};

            encodeResponse(
                buffer,
                sizeof(buffer),
                CLIENT_REQUEST_ID
            );

            sendRaw(
                connection.server,
                buffer,
                RESPONSE_SIZE - 1
            );

            check(
                shutdown(
                    connection.server,
                    SD_SEND
                ) == 0,
                "Server send shutdown failed"
            );

            UserResponseReceiver receiver(
                connection.client
            );

            ReceivedUserResponse response =
                makeSentinel();

            check(
                receiver.receive(
                    CLIENT_REQUEST_ID,
                    response,
                    TEST_TIMEOUT_MS
                ) == ERROR_INVALID_DATA,
                "Incomplete closed response was accepted"
            );

            checkUnchanged(response);

            std::cout
                << "[PASS] Incomplete user response on closure test\n";
    }

    void testInvalidConfiguration()
    {
        ReceivedUserResponse response =
            makeSentinel();

        UserResponseReceiver invalidReceiver(
            INVALID_SOCKET
        );

        check(
            invalidReceiver.receive(
                CLIENT_REQUEST_ID,
                response,
                TEST_TIMEOUT_MS
            ) == WSAENOTSOCK,
            "Invalid response socket accepted"
        );

        checkUnchanged(response);

        TcpPair connection;

        UserResponseReceiver receiver(
            connection.client
        );

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                0
            ) == WSAEINVAL,
            "Zero response timeout accepted"
        );

        checkUnchanged(response);

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                response,
                INFINITE
            ) == WSAEINVAL,
            "Infinite response timeout accepted"
        );

        checkUnchanged(response);

        std::cout
            << "[PASS] Invalid user response configuration test\n";
    }
}

// Runs all user response receiver tests.
void runUserResponseReceiverTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testSuccessfulResponse();

    testCancelledResponse();

    testBufferedResponses();

    testFragmentedResponse();

    testMismatchedRequestId();

    testUnexpectedMessage();

    testInvalidSummary();

    testResponseTimeout();

    testPartialResponseTimeout();

    testPeerDisconnection();

    testIncompleteResponseOnClosure();

    testInvalidConfiguration();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All user response receiver tests passed.\n";
}