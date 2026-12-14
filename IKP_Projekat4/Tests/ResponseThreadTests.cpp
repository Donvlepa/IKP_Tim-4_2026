#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "ResponseThread.h"
#include "RequestRegistry.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr uint64_t WORKER_ID = 7;

    constexpr uint8_t RESULT_DATA[] =
    {
        10, 20, 30
    };

    constexpr std::size_t RESPONSE_SIZE =
        Constants::HEADER_SIZE +
        Constants::RESPONSE_FIXED_SIZE +
        sizeof(RESULT_DATA);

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

    template<typename Predicate>
    void waitUntil(
        Predicate predicate,
        const char* message)
    {
        const uint64_t started =
            GetTickCount64();

        while (!predicate())
        {
            check(
                GetTickCount64() - started <
                TEST_TIMEOUT_MS,
                message
            );

            Sleep(1);
        }
    }

    // Owns a real loopback TCP connection.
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

    // Registers and completes one request.
    uint64_t completeRequest(
        RequestRegistry& registry,
        SOCKET socketHandle,
        uint64_t sessionId,
        uint64_t clientRequestId)
    {
        const uint8_t requestData[] =
        {
            10, 20, 30, 40, 50
        };

        RequestPayload request;

        request.clientRequestId =
            clientRequestId;

        request.priority =
            Priority::HIGH;

        request.data =
            requestData;

        request.dataSize =
            sizeof(requestData);

        uint64_t lbRequestId = 0;

        checkResult(
            registry.submit(
                socketHandle,
                sessionId,
                request,
                lbRequestId),
            "Request submission failed"
        );

        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(
                scheduler,
                reservation),
            "Request reservation failed"
        );

        check(
            reservation.lbRequestId ==
            lbRequestId,
            "Incorrect reserved request"
        );

        RequestAssignment assignment;

        checkResult(
            registry.startAssignment(
                lbRequestId,
                WORKER_ID,
                assignment),
            "Request assignment failed"
        );

        ResultPayload result;

        result.lbRequestId =
            assignment.lbRequestId;

        result.attemptId =
            assignment.attemptId;

        result.result =
            RESULT_DATA;

        result.resultSize =
            sizeof(RESULT_DATA);

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "Request completion failed"
        );

        return lbRequestId;
    }

    RegisteredRequestInfo getRequest(
        RequestRegistry& registry,
        uint64_t lbRequestId)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(
                lbRequestId,
                information),
            "Request metadata unavailable"
        );

        return information;
    }

    void receiveResponse(
        SOCKET socketHandle,
        MessageReceiver& receiver,
        uint64_t clientRequestId)
    {
        waitUntil(
            [&]()
            {
                int socketError = 0;

                const ReceiveStatus status =
                    receiver.receive(
                        socketHandle,
                        socketError
                    );

                if (status ==
                    ReceiveStatus::MessageReady)
                {
                    return true;
                }

                check(
                    status ==
                    ReceiveStatus::WouldBlock,
                    "RESPONSE reception failed"
                );

                return false;
            },
            "RESPONSE reception timed out"
        );

        MessageHeader header = {};

        const uint8_t* data = nullptr;

        check(
            receiver.getMessage(
                header,
                data),
            "RESPONSE header unavailable"
        );

        check(
            header.type ==
            MessageType::RESPONSE &&

            header.version ==
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::RESPONSE_FIXED_SIZE +
            sizeof(RESULT_DATA),
            "Incorrect RESPONSE header"
        );

        ResponsePayload response;

        check(
            PayloadCodec::deserializeResponse(
                data,
                header.length,
                response),
            "RESPONSE deserialization failed"
        );

        check(
            response.clientRequestId ==
            clientRequestId &&

            response.status ==
            ResponseStatus::SUCCESS &&

            response.resultSize ==
            sizeof(RESULT_DATA) &&

            response.result != nullptr,
            "Incorrect RESPONSE metadata"
        );

        check(
            std::memcmp(
                response.result,
                RESULT_DATA,
                sizeof(RESULT_DATA)
            ) == 0,
            "Incorrect RESPONSE data"
        );

        check(
            receiver.consumeMessage(),
            "RESPONSE consumption failed"
        );
    }

    void checkNoMessage(
        SOCKET socketHandle,
        MessageReceiver& receiver)
    {
        int socketError = 0;

        check(
            receiver.receive(
                socketHandle,
                socketError
            ) == ReceiveStatus::WouldBlock,
            "Unexpected RESPONSE message"
        );
    }

    void checkEmptyQueue(
        RequestRegistry& registry)
    {
        check(
            registry.getResponseQueueSize() == 0,
            "Response queue is not empty"
        );

        check(
            WaitForSingleObject(
                registry.getResponsesSemaphore(),
                0
            ) == WAIT_TIMEOUT,
            "Unexpected response semaphore signal"
        );
    }

    void waitForSentResponses(
        ResponseThread& to,
        uint64_t count)
    {
        waitUntil(
            [&]()
            {
                const ResponseThreadStatistics statistics =
                    to.getStatistics();

                checkResult(
                    statistics.lastError,
                    "TO internal failure"
                );

                check(
                    statistics.running,
                    "TO stopped unexpectedly"
                );

                return
                    statistics.sentResponses ==
                    count;
            },
            "Response delivery count timed out"
        );
    }

    void testIdleLifecycle()
    {
        RequestRegistry registry;

        ResponseThread to(registry);

        check(
            !to.getStatistics().running,
            "TO is initially running"
        );

        checkResult(
            to.stop(),
            "Inactive TO stop failed"
        );

        check(
            to.start(0) == WSAEINVAL,
            "Zero send timeout accepted"
        );

        check(
            to.start(INFINITE) == WSAEINVAL,
            "Infinite send timeout accepted"
        );

        checkResult(
            to.start(),
            "TO startup failed"
        );

        check(
            to.start() == WSAEALREADY,
            "TO started twice"
        );

        waitUntil(
            [&]()
            {
                return
                    to.getStatistics().idleCycles > 0;
            },
            "TO did not enter idle waiting"
        );

        checkResult(
            to.stop(),
            "Idle TO shutdown failed"
        );

        checkResult(
            to.stop(),
            "Repeated TO shutdown failed"
        );

        const ResponseThreadStatistics statistics =
            to.getStatistics();

        check(
            !statistics.running &&

            statistics.sentResponses == 0 &&
            statistics.skippedResponses == 0 &&
            statistics.failedResponses == 0 &&
            statistics.totalBytesSent == 0 &&
            statistics.lastError == 0,
            "Incorrect idle TO statistics"
        );

        checkEmptyQueue(registry);

        std::cout
            << "[PASS] Output thread idle lifecycle test\n";
    }

    void testAutomaticResponseDelivery()
    {
        TcpPair connection;

        RequestRegistry registry;

        ResponseThread to(registry);

        // Queue a completed response before TO starts.
        const uint64_t firstId =
            completeRequest(
                registry,
                connection.server,
                1,
                101
            );

        check(
            registry.getResponseQueueSize() == 1,
            "Prequeued response missing"
        );

        checkResult(
            to.start(),
            "TO startup failed"
        );

        MessageReceiver receiver;

        receiveResponse(
            connection.client,
            receiver,
            101
        );

        waitForSentResponses(
            to,
            1
        );

        // Queue more responses while TO is running.
        const uint64_t secondId =
            completeRequest(
                registry,
                connection.server,
                1,
                102
            );

        const uint64_t thirdId =
            completeRequest(
                registry,
                connection.server,
                1,
                103
            );

        receiveResponse(
            connection.client,
            receiver,
            102
        );

        receiveResponse(
            connection.client,
            receiver,
            103
        );

        waitForSentResponses(
            to,
            3
        );

        checkResult(
            to.stop(),
            "TO shutdown failed"
        );

        const ResponseThreadStatistics statistics =
            to.getStatistics();

        check(
            statistics.sentResponses == 3 &&
            statistics.failedResponses == 0 &&
            statistics.skippedResponses == 0 &&

            statistics.totalBytesSent ==
            3ULL * RESPONSE_SIZE &&

            statistics.lastResult.status ==
            ResponseDeliveryStatus::Sent &&

            statistics.lastResult.lbRequestId ==
            thirdId &&

            statistics.lastResult.clientRequestId ==
            103 &&

            statistics.lastError == 0,
            "Incorrect automatic delivery statistics"
        );

        check(
            getRequest(
                registry,
                firstId
            ).responseSent &&

            getRequest(
                registry,
                secondId
            ).responseSent &&

            getRequest(
                registry,
                thirdId
            ).responseSent,
            "Response transmission was not recorded"
        );

        checkEmptyQueue(registry);

        checkNoMessage(
            connection.client,
            receiver
        );

        std::cout
            << "       Sent responses: "
            << statistics.sentResponses
            << "\n"

            << "       Total RESPONSE bytes: "
            << statistics.totalBytesSent
            << "\n";

        std::cout
            << "[PASS] Automatic response delivery test\n";
    }

    void testDisconnectedUserIsolation()
    {
        TcpPair disconnectedConnection;

        TcpPair validConnection;

        RequestRegistry registry;

        ResponseThread to(registry);

        const uint64_t firstId =
            completeRequest(
                registry,
                disconnectedConnection.server,
                1,
                200
            );

        check(
            registry.markUserDisconnected(1) == 1,
            "User session invalidation failed"
        );

        const uint64_t secondId =
            completeRequest(
                registry,
                validConnection.server,
                2,
                200
            );

        checkResult(
            to.start(),
            "TO startup failed"
        );

        MessageReceiver validReceiver;

        receiveResponse(
            validConnection.client,
            validReceiver,
            200
        );

        waitForSentResponses(
            to,
            1
        );

        checkResult(
            to.stop(),
            "TO shutdown failed"
        );

        const ResponseThreadStatistics statistics =
            to.getStatistics();

        check(
            statistics.sentResponses == 1 &&
            statistics.skippedResponses == 1 &&
            statistics.failedResponses == 0 &&

            statistics.totalBytesSent ==
            RESPONSE_SIZE &&

            statistics.lastError == 0,
            "Incorrect disconnected user statistics"
        );

        const RegisteredRequestInfo firstInfo =
            getRequest(
                registry,
                firstId
            );

        const RegisteredRequestInfo secondInfo =
            getRequest(
                registry,
                secondId
            );

        check(
            firstInfo.status ==
            RequestStatus::COMPLETED &&

            !firstInfo.userConnected &&
            !firstInfo.responseSent &&

            secondInfo.userConnected &&
            secondInfo.responseSent,
            "Disconnected session affected another user"
        );

        MessageReceiver disconnectedReceiver;

        checkNoMessage(
            disconnectedConnection.client,
            disconnectedReceiver
        );

        checkEmptyQueue(registry);

        std::cout
            << "       Sent responses: "
            << statistics.sentResponses
            << "\n"

            << "       Skipped responses: "
            << statistics.skippedResponses
            << "\n";

        std::cout
            << "[PASS] Output thread disconnected user isolation test\n";
    }

    void testTransportFailureIsolation()
    {
        TcpPair failedConnection;

        TcpPair validConnection;

        RequestRegistry registry;

        ResponseThread to(registry);

        const uint64_t firstId =
            completeRequest(
                registry,
                failedConnection.server,
                1,
                301
            );

        const uint64_t secondId =
            completeRequest(
                registry,
                failedConnection.server,
                1,
                302
            );

        const uint64_t thirdId =
            completeRequest(
                registry,
                validConnection.server,
                2,
                303
            );

        // Force a send failure on the first user socket.
        check(
            shutdown(
                failedConnection.server,
                SD_SEND
            ) == 0,
            "Send shutdown failed"
        );

        checkResult(
            to.start(),
            "TO startup failed"
        );

        MessageReceiver receiver;

        receiveResponse(
            validConnection.client,
            receiver,
            303
        );

        waitForSentResponses(
            to,
            1
        );

        checkResult(
            to.stop(),
            "TO shutdown failed"
        );

        const ResponseThreadStatistics statistics =
            to.getStatistics();

        check(
            statistics.sentResponses == 1 &&
            statistics.failedResponses == 1 &&
            statistics.skippedResponses == 1 &&

            statistics.lastTransportError != 0 &&

            statistics.totalBytesSent ==
            RESPONSE_SIZE &&

            statistics.lastError == 0,
            "Incorrect transport failure statistics"
        );

        const RegisteredRequestInfo firstInfo =
            getRequest(
                registry,
                firstId
            );

        const RegisteredRequestInfo secondInfo =
            getRequest(
                registry,
                secondId
            );

        const RegisteredRequestInfo thirdInfo =
            getRequest(
                registry,
                thirdId
            );

        check(
            !firstInfo.userConnected &&
            !firstInfo.responseSent &&

            !secondInfo.userConnected &&
            !secondInfo.responseSent &&

            thirdInfo.userConnected &&
            thirdInfo.responseSent,
            "Failed session was not isolated"
        );

        check(
            registry.getFatalError() == 0,
            "Recoverable failure corrupted registry health"
        );

        checkEmptyQueue(registry);

        std::cout
            << "       Failed responses: "
            << statistics.failedResponses
            << "\n"

            << "       Skipped responses: "
            << statistics.skippedResponses
            << "\n"

            << "       Sent responses: "
            << statistics.sentResponses
            << "\n";

        std::cout
            << "[PASS] Output thread transport failure isolation test\n";
    }

    void testNormalRestart()
    {
        TcpPair connection;

        RequestRegistry registry;

        ResponseThread to(registry);

        checkResult(
            to.start(),
            "Initial TO startup failed"
        );

        const uint64_t firstId =
            completeRequest(
                registry,
                connection.server,
                1,
                401
            );

        MessageReceiver receiver;

        receiveResponse(
            connection.client,
            receiver,
            401
        );

        waitForSentResponses(
            to,
            1
        );

        checkResult(
            to.stop(),
            "Initial TO shutdown failed"
        );

        // Queue a new response while TO is stopped.
        const uint64_t secondId =
            completeRequest(
                registry,
                connection.server,
                1,
                402
            );

        check(
            registry.getResponseQueueSize() == 1,
            "Pending response was lost while stopped"
        );

        checkResult(
            to.start(),
            "TO restart failed"
        );

        receiveResponse(
            connection.client,
            receiver,
            402
        );

        waitForSentResponses(
            to,
            1
        );

        checkResult(
            to.stop(),
            "Restarted TO shutdown failed"
        );

        const ResponseThreadStatistics statistics =
            to.getStatistics();

        check(
            !statistics.running &&

            statistics.sentResponses == 1 &&
            statistics.totalBytesSent ==
            RESPONSE_SIZE &&

            statistics.lastResult.lbRequestId ==
            secondId &&

            statistics.lastError == 0,
            "Incorrect restart statistics"
        );

        check(
            getRequest(
                registry,
                firstId
            ).responseSent &&

            getRequest(
                registry,
                secondId
            ).responseSent,
            "Response flags were lost across restart"
        );

        checkEmptyQueue(registry);

        checkNoMessage(
            connection.client,
            receiver
        );

        std::cout
            << "[PASS] Output thread restart test\n";
    }

    void testFatalSemaphoreError()
    {
        RequestRegistry registry;

        ResponseThread to(registry);

        checkResult(
            to.start(),
            "TO startup failed"
        );

        // Inject an invalid signal without a queue item.
        check(
            ReleaseSemaphore(
                registry.getResponsesSemaphore(),
                1,
                nullptr
            ) != FALSE,
            "Fault injection failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !to.getStatistics().running;
            },
            "TO did not stop after fatal error"
        );

        const ResponseThreadStatistics statistics =
            to.getStatistics();

        check(
            statistics.lastError ==
            ERROR_INVALID_DATA &&

            statistics.lastResult.status ==
            ResponseDeliveryStatus::Fatal &&

            statistics.sentResponses == 0 &&

            registry.getFatalError() ==
            ERROR_INVALID_DATA,
            "Fatal semaphore error was not detected"
        );

        check(
            to.stop() == ERROR_INVALID_DATA,
            "Fatal TO error was not preserved"
        );

        check(
            to.start() == ERROR_INVALID_DATA,
            "TO restarted after a fatal error"
        );

        std::cout
            << "[PASS] Output thread fatal semaphore error test\n";
    }

    void testInvalidRegistry()
    {
        RequestRegistry registry(0);

        ResponseThread to(registry);

        check(
            to.start() == WSAEINVAL,
            "TO accepted an invalid registry"
        );

        check(
            !to.getStatistics().running,
            "Invalid TO became active"
        );

        checkResult(
            to.stop(),
            "Invalid TO cleanup failed"
        );

        std::cout
            << "[PASS] Output thread invalid registry test\n";
    }
}

// Runs all output thread tests.
void runResponseThreadTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testIdleLifecycle();

    testAutomaticResponseDelivery();

    testDisconnectedUserIsolation();

    testTransportFailureIsolation();

    testNormalRestart();

    testFatalSemaphoreError();

    testInvalidRegistry();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All response thread tests passed.\n";
}