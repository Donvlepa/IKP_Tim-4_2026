#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>

#include "WorkerProcessingThread.h"
#include "WorkerHeartbeatThread.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "RequestProcessor.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 10000;

    constexpr uint32_t TEST_INTERVAL_MS = 20;

    constexpr uint64_t REQUEST_COUNT = 12;

    constexpr std::size_t RESULT_BYTES =
        Constants::HEADER_SIZE +
        Constants::RESULT_FIXED_SIZE +
        RequestProcessor::RESULT_SIZE;

    constexpr std::size_t HEARTBEAT_BYTES =
        Constants::HEADER_SIZE +
        Constants::HEARTBEAT_PAYLOAD_SIZE;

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

    struct SharedSendState
    {
        CRITICAL_SECTION lock;

        int error = 0;

        SharedSendState()
        {
            InitializeCriticalSection(
                &lock
            );
        }

        ~SharedSendState()
        {
            DeleteCriticalSection(
                &lock
            );
        }

        int getError()
        {
            EnterCriticalSection(
                &lock
            );

            const int current =
                error;

            LeaveCriticalSection(
                &lock
            );

            return current;
        }

        void setError(
            int value)
        {
            EnterCriticalSection(
                &lock
            );

            error =
                value;

            LeaveCriticalSection(
                &lock
            );
        }

        SharedSendState(
            const SharedSendState&
        ) = delete;

        SharedSendState& operator=(
            const SharedSendState&
            ) = delete;
    };

    struct WorkerFixture
    {
        TcpPair connection;

        SharedSendState shared;

        WorkerProcessingThread tp;

        WorkerHeartbeatThread thb;

        WorkerFixture()
            : tp(
                connection.client,
                shared.lock,
                &shared.error
            ),
            thb(
                connection.client,
                shared.lock,
                &shared.error
            )
        {
        }

        WorkerFixture(
            const WorkerFixture&
        ) = delete;

        WorkerFixture& operator=(
            const WorkerFixture&
            ) = delete;
    };

    void sendAssignment(
        WorkerFixture& fixture,
        uint64_t requestId)
    {
        const uint8_t data[] =
        {
            static_cast<uint8_t>(requestId),
            50,
            100
        };

        AssignPayload assignment;

        assignment.lbRequestId =
            requestId;

        assignment.attemptId = 1;

        assignment.priority =
            Priority::HIGH;

        assignment.data =
            data;

        assignment.dataSize =
            static_cast<uint32_t>(
                sizeof(data)
                );

        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                fixture.connection.server,
                assignment,
                bytesSent,
                TEST_TIMEOUT_MS),
            "ASSIGN sending failed"
        );

        check(
            bytesSent ==
            Constants::HEADER_SIZE +
            Constants::ASSIGN_FIXED_SIZE +
            sizeof(data),
            "Incorrect ASSIGN transmission size"
        );
    }

    void checkWorkerHealth(
        WorkerFixture& fixture)
    {
        const WorkerProcessingStatistics tp =
            fixture.tp.getStatistics();

        const WorkerHeartbeatStatistics thb =
            fixture.thb.getStatistics();

        check(
            tp.running &&
            thb.running,
            "Worker thread stopped unexpectedly"
        );

        checkResult(
            tp.lastError,
            "TP internal error"
        );

        checkResult(
            thb.lastError,
            "THB internal error"
        );

        checkResult(
            fixture.shared.getError(),
            "Shared worker stream error"
        );
    }

    void testConcurrentWorkerMessages()
    {
        WorkerFixture fixture;

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        checkResult(
            fixture.thb.start(
                TEST_INTERVAL_MS),
            "THB startup failed"
        );

        for (uint64_t id = 1;
            id <= REQUEST_COUNT;
            ++id)
        {
            sendAssignment(
                fixture,
                id
            );

            Sleep(5);
        }

        MessageReceiver receiver;

        uint64_t receivedResults = 0;

        uint64_t receivedHeartbeats = 0;

        waitUntil(
            [&]()
            {
                checkWorkerHealth(
                    fixture
                );

                int socketError = 0;

                const ReceiveStatus status =
                    receiver.receive(
                        fixture.connection.server,
                        socketError
                    );

                if (status ==
                    ReceiveStatus::WouldBlock)
                {
                    return false;
                }

                check(
                    status ==
                    ReceiveStatus::MessageReady,
                    "Concurrent worker message reception failed"
                );

                MessageHeader header = {};

                const uint8_t* payload = nullptr;

                check(
                    receiver.getMessage(
                        header,
                        payload),
                    "Worker message unavailable"
                );

                check(
                    header.version ==
                    Constants::PROTOCOL_VERSION,
                    "Incorrect worker protocol version"
                );

                if (header.type ==
                    MessageType::HEARTBEAT)
                {
                    check(
                        header.length ==
                        Constants::HEARTBEAT_PAYLOAD_SIZE,
                        "Corrupted HEARTBEAT frame"
                    );

                    ++receivedHeartbeats;
                }
                else
                {
                    check(
                        header.type ==
                        MessageType::RESULT &&

                        header.length ==
                        Constants::RESULT_FIXED_SIZE +
                        RequestProcessor::RESULT_SIZE,
                        "Corrupted RESULT frame"
                    );

                    ResultPayload result;

                    check(
                        PayloadCodec::deserializeResult(
                            payload,
                            header.length,
                            result),
                        "RESULT deserialization failed"
                    );

                    const uint64_t expectedId =
                        receivedResults + 1;

                    check(
                        receivedResults <
                        REQUEST_COUNT &&

                        result.lbRequestId ==
                        expectedId &&

                        result.attemptId == 1,

                        "Incorrect RESULT identity"
                    );

                    ProcessingSummary summary;

                    check(
                        RequestProcessor::decodeSummary(
                            result.result,
                            result.resultSize,
                            summary),
                        "RESULT summary decoding failed"
                    );

                    check(
                        summary.sampleCount == 3 &&

                        summary.sum ==
                        expectedId + 150 &&

                        summary.minimum ==
                        expectedId &&

                        summary.maximum == 100,
                        "Incorrect processing result"
                    );

                    ++receivedResults;
                }

                check(
                    receiver.consumeMessage(),
                    "Worker message consumption failed"
                );

                return
                    receivedResults ==
                    REQUEST_COUNT &&

                    receivedHeartbeats >= 2;
            },
            "Concurrent worker messages timed out"
        );

        waitUntil(
            [&]()
            {
                checkWorkerHealth(
                    fixture
                );

                return
                    fixture.tp
                    .getStatistics()
                    .sentResults ==
                    REQUEST_COUNT &&

                    fixture.thb
                    .getStatistics()
                    .sentHeartbeats >=
                    receivedHeartbeats;
            },
            "Worker statistics timed out"
        );

        checkResult(
            fixture.thb.stop(),
            "THB shutdown failed"
        );

        checkResult(
            fixture.tp.stop(),
            "TP shutdown failed"
        );

        const WorkerProcessingStatistics tp =
            fixture.tp.getStatistics();

        const WorkerHeartbeatStatistics thb =
            fixture.thb.getStatistics();

        check(
            !tp.running &&

            tp.receivedAssignments ==
            REQUEST_COUNT &&

            tp.processedAssignments ==
            REQUEST_COUNT &&

            tp.sentResults ==
            REQUEST_COUNT &&

            tp.totalBytesSent ==
            REQUEST_COUNT * RESULT_BYTES &&

            tp.lastRequestId ==
            REQUEST_COUNT &&

            tp.lastAttemptId == 1 &&

            tp.lastError == 0 &&

            tp.shutdownError == 0,
            "Incorrect final TP statistics"
        );

        check(
            !thb.running &&

            thb.sentHeartbeats >=
            receivedHeartbeats &&

            thb.totalBytesSent ==
            thb.sentHeartbeats *
            HEARTBEAT_BYTES &&

            thb.lastError == 0 &&

            thb.shutdownError == 0,
            "Incorrect final THB statistics"
        );

        checkResult(
            fixture.shared.getError(),
            "Unexpected shared transmission failure"
        );

        // Drain any heartbeats sent before THB stopped.
        while (receivedHeartbeats <
            thb.sentHeartbeats)
        {
            waitUntil(
                [&]()
                {
                    int socketError = 0;

                    const ReceiveStatus status =
                        receiver.receive(
                            fixture.connection.server,
                            socketError
                        );

                    if (status ==
                        ReceiveStatus::WouldBlock)
                    {
                        return false;
                    }

                    check(
                        status ==
                        ReceiveStatus::MessageReady,
                        "Pending worker message reception failed"
                    );

                    MessageHeader header = {};

                    const uint8_t* payload =
                        nullptr;

                    check(
                        receiver.getMessage(
                            header,
                            payload),
                        "Pending heartbeat unavailable"
                    );

                    check(
                        header.type ==
                        MessageType::HEARTBEAT &&

                        header.version ==
                        Constants::PROTOCOL_VERSION &&

                        header.length ==
                        Constants::HEARTBEAT_PAYLOAD_SIZE,
                        "Unexpected extra worker message"
                    );

                    check(
                        receiver.consumeMessage(),
                        "Pending heartbeat consumption failed"
                    );

                    return true;
                },
                "Pending heartbeat reception timed out"
            );

            ++receivedHeartbeats;
        }

        int socketError = 0;

        check(
            receiver.receive(
                fixture.connection.server,
                socketError
            ) == ReceiveStatus::WouldBlock,
            "Unexpected message after worker shutdown"
        );

        std::cout
            << "       Processed assignments: "
            << tp.processedAssignments << "\n"

            << "       Received results: "
            << receivedResults << "\n"

            << "       Received heartbeats: "
            << receivedHeartbeats << "\n"

            << "       Total RESULT bytes: "
            << tp.totalBytesSent << "\n"

            << "       Total HEARTBEAT bytes: "
            << thb.totalBytesSent << "\n";

        std::cout
            << "[PASS] Concurrent TP and THB transmission test\n";
    }

    void testProcessingFailurePropagation()
    {
        WorkerFixture fixture;

        check(
            shutdown(
                fixture.connection.client,
                SD_SEND
            ) == 0,
            "Worker send shutdown failed"
        );

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        sendAssignment(
            fixture,
            1
        );

        waitUntil(
            [&]()
            {
                return
                    !fixture.tp
                    .getStatistics()
                    .running;
            },
            "TP did not stop after send failure"
        );

        const WorkerProcessingStatistics tp =
            fixture.tp.getStatistics();

        const int sharedError =
            fixture.shared.getError();

        check(
            sharedError != 0 &&

            tp.lastError ==
            sharedError &&

            tp.processedAssignments == 1 &&

            tp.sentResults == 0,

            "TP failure was not shared"
        );

        check(
            fixture.tp.stop() ==
            sharedError,
            "TP send error was not preserved"
        );

        checkResult(
            fixture.thb.start(
                TEST_INTERVAL_MS),
            "THB startup failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !fixture.thb
                    .getStatistics()
                    .running;
            },
            "THB did not observe TP failure"
        );

        const WorkerHeartbeatStatistics thb =
            fixture.thb.getStatistics();

        check(
            thb.lastError ==
            sharedError &&

            thb.sentHeartbeats == 0 &&

            thb.totalBytesSent == 0 &&

            fixture.shared.getError() ==
            sharedError,
            "THB ignored the shared TP failure"
        );

        check(
            fixture.thb.stop() ==
            sharedError,
            "Shared TP failure was not preserved by THB"
        );

        std::cout
            << "[PASS] TP send failure propagation to THB test\n";
    }

    void testHeartbeatFailurePropagation()
    {
        WorkerFixture fixture;

        check(
            shutdown(
                fixture.connection.client,
                SD_SEND
            ) == 0,
            "Worker send shutdown failed"
        );

        checkResult(
            fixture.thb.start(
                TEST_INTERVAL_MS),
            "THB startup failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !fixture.thb
                    .getStatistics()
                    .running;
            },
            "THB did not stop after send failure"
        );

        const WorkerHeartbeatStatistics thb =
            fixture.thb.getStatistics();

        const int sharedError =
            fixture.shared.getError();

        check(
            sharedError != 0 &&

            thb.lastError ==
            sharedError &&

            thb.sentHeartbeats == 0,
            "THB failure was not shared"
        );

        const int expectedStopError =
            thb.shutdownError != 0
            ? thb.shutdownError
            : sharedError;

        check(
            fixture.thb.stop() ==
            expectedStopError,
            "THB send error was not preserved"
        );

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !fixture.tp
                    .getStatistics()
                    .running;
            },
            "TP did not observe THB failure"
        );

        const WorkerProcessingStatistics tp =
            fixture.tp.getStatistics();

        check(
            tp.lastError ==
            sharedError &&

            tp.receivedAssignments == 0 &&

            tp.processedAssignments == 0 &&

            tp.sentResults == 0 &&

            fixture.shared.getError() ==
            sharedError,
            "TP ignored the shared THB failure"
        );

        check(
            fixture.tp.stop() ==
            sharedError,
            "Shared THB failure was not preserved by TP"
        );

        std::cout
            << "[PASS] THB send failure propagation to TP test\n";
    }

    void testFailedStreamProtection()
    {
        WorkerFixture fixture;

        // Inject a terminal send error without
        // shutting down the underlying TCP socket.
        constexpr int INJECTED_ERROR =
            WSAETIMEDOUT;

        fixture.shared.setError(
            INJECTED_ERROR
        );

        sendAssignment(
            fixture,
            1
        );

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        checkResult(
            fixture.thb.start(
                TEST_INTERVAL_MS),
            "THB startup failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !fixture.tp
                    .getStatistics()
                    .running &&

                    !fixture.thb
                    .getStatistics()
                    .running;
            },
            "Worker threads ignored a failed stream"
        );

        check(
            fixture.tp.stop() ==
            INJECTED_ERROR &&

            fixture.thb.stop() ==
            INJECTED_ERROR,
            "Injected stream error was not preserved"
        );

        const WorkerProcessingStatistics tp =
            fixture.tp.getStatistics();

        const WorkerHeartbeatStatistics thb =
            fixture.thb.getStatistics();

        check(
            tp.receivedAssignments == 0 &&
            tp.processedAssignments == 0 &&
            tp.sentResults == 0 &&
            tp.totalBytesSent == 0 &&

            thb.sentHeartbeats == 0 &&
            thb.totalBytesSent == 0,
            "A worker thread used an invalidated stream"
        );

        MessageReceiver receiver;

        int socketError = 0;

        check(
            receiver.receive(
                fixture.connection.server,
                socketError
            ) == ReceiveStatus::WouldBlock,

            "Data was transmitted on a failed stream"
        );

        check(
            fixture.shared.getError() ==
            INJECTED_ERROR,
            "Original transmission error was overwritten"
        );

        std::cout
            << "[PASS] Shared failed stream protection test\n";
    }
}

// Runs worker thread integration tests.
void runWorkerThreadIntegrationTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testConcurrentWorkerMessages();

    testProcessingFailurePropagation();

    testHeartbeatFailurePropagation();

    testFailedStreamProtection();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All worker thread integration tests passed.\n";
}