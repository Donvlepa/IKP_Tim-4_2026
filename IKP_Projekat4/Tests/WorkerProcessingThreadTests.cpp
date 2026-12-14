#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>

#include "WorkerProcessingThread.h"
#include "RequestProcessor.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr std::size_t RESULT_MESSAGE_SIZE =
        Constants::HEADER_SIZE +
        Constants::RESULT_FIXED_SIZE +
        RequestProcessor::RESULT_SIZE;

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
                "Local port retrieval failed"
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

    // Owns the shared send critical section.
    struct SendLock
    {
        CRITICAL_SECTION lock;

        SendLock() noexcept
        {
            InitializeCriticalSection(
                &lock
            );
        }

        ~SendLock() noexcept
        {
            DeleteCriticalSection(
                &lock
            );
        }

        SendLock(const SendLock&) = delete;

        SendLock& operator=(
            const SendLock&
            ) = delete;
    };

    // Owns all processing test resources.
    struct ProcessingFixture
    {
        TcpPair connection;

        SendLock sendLock;

        WorkerProcessingThread tp;

        ProcessingFixture()
            : tp(
                connection.client,
                sendLock.lock
            )
        {
        }
    };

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
            "Protocol message sending failed"
        );

        check(
            bytesSent > 0,
            "No protocol data was sent"
        );
    }

    AssignPayload makeAssignment(
        uint64_t requestId,
        uint64_t attemptId,
        Priority priority,
        const uint8_t* data,
        uint32_t size)
    {
        AssignPayload assignment;

        assignment.lbRequestId =
            requestId;

        assignment.attemptId =
            attemptId;

        assignment.priority =
            priority;

        assignment.data =
            data;

        assignment.dataSize =
            size;

        return assignment;
    }

    ProcessingSummary receiveResult(
        ProcessingFixture& fixture,
        MessageReceiver& receiver,
        const AssignPayload& assignment)
    {
        waitUntil(
            [&]()
            {
                checkResult(
                    fixture.tp.getStatistics()
                    .lastError,
                    "Worker processing failed"
                );

                int socketError = 0;

                const ReceiveStatus status =
                    receiver.receive(
                        fixture.connection.server,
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
                    "RESULT reception failed"
                );

                return false;
            },
            "RESULT reception timed out"
        );

        MessageHeader header = {};

        const uint8_t* data = nullptr;

        check(
            receiver.getMessage(
                header,
                data),
            "Received message unavailable"
        );

        check(
            header.type ==
            MessageType::RESULT &&

            header.version ==
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::RESULT_FIXED_SIZE +
            RequestProcessor::RESULT_SIZE,
            "Incorrect RESULT header"
        );

        ResultPayload result;

        check(
            PayloadCodec::deserializeResult(
                data,
                header.length,
                result),
            "RESULT deserialization failed"
        );

        check(
            result.lbRequestId ==
            assignment.lbRequestId &&

            result.attemptId ==
            assignment.attemptId &&

            result.resultSize ==
            RequestProcessor::RESULT_SIZE,
            "Incorrect RESULT metadata"
        );

        ProcessingSummary summary;

        check(
            RequestProcessor::decodeSummary(
                result.result,
                result.resultSize,
                summary),
            "Processing summary decoding failed"
        );

        check(
            receiver.consumeMessage(),
            "RESULT consumption failed"
        );

        return summary;
    }

    void checkSummary(
        const ProcessingSummary& summary,
        uint32_t count,
        uint32_t sum,
        uint8_t minimum,
        uint8_t maximum)
    {
        check(
            summary.sampleCount == count &&
            summary.sum == sum &&
            summary.minimum == minimum &&
            summary.maximum == maximum,
            "Incorrect processing summary"
        );
    }

    void waitForStop(
        ProcessingFixture& fixture)
    {
        waitUntil(
            [&]()
            {
                return !fixture.tp
                    .getStatistics()
                    .running;
            },
            "Worker processing thread did not stop"
        );
    }

    void testIdleLifecycle()
    {
        ProcessingFixture fixture;

        check(
            !fixture.tp.getStatistics().running,
            "TP is initially running"
        );

        checkResult(
            fixture.tp.stop(),
            "Inactive TP stop failed"
        );

        check(
            fixture.tp.start(0) ==
            WSAEINVAL,
            "Zero send timeout was accepted"
        );

        check(
            fixture.tp.start(INFINITE) ==
            WSAEINVAL,
            "Infinite send timeout was accepted"
        );

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        check(
            fixture.tp.start() ==
            WSAEALREADY,
            "TP was started twice"
        );

        check(
            fixture.tp.getStatistics().running,
            "TP did not become active"
        );

        checkResult(
            fixture.tp.stop(),
            "Idle TP shutdown failed"
        );

        checkResult(
            fixture.tp.stop(),
            "Repeated TP shutdown failed"
        );

        const WorkerProcessingStatistics statistics =
            fixture.tp.getStatistics();

        check(
            !statistics.running &&
            !statistics.peerClosed &&
            statistics.receivedAssignments == 0 &&
            statistics.processedAssignments == 0 &&
            statistics.sentResults == 0 &&
            statistics.lastError == 0,
            "Incorrect idle TP statistics"
        );

        check(
            fixture.tp.start() ==
            WSAEALREADY,
            "TP restarted on a previously used stream"
        );

        std::cout
            << "[PASS] Worker processing thread lifecycle test\n";
    }

    void testMultipleAssignments()
    {
        ProcessingFixture fixture;

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        const uint8_t firstData[] =
        {
            10, 20, 30, 40, 50
        };

        const uint8_t secondData[] =
        {
            255, 0, 5
        };

        const AssignPayload assignments[] =
        {
            makeAssignment(
                101,
                1,
                Priority::HIGH,
                firstData,
                sizeof(firstData)
            ),

            makeAssignment(
                102,
                1,
                Priority::MEDIUM,
                secondData,
                sizeof(secondData)
            ),

            makeAssignment(
                101,
                2,
                Priority::HIGH,
                firstData,
                sizeof(firstData)
            ),

            makeAssignment(
                103,
                1,
                Priority::LOW,
                nullptr,
                0
            )
        };

        MessageReceiver receiver;

        for (std::size_t i = 0; i < 4; ++i)
        {
            sendChecked(
                fixture.connection.server,
                assignments[i]
            );

            const ProcessingSummary summary =
                receiveResult(
                    fixture,
                    receiver,
                    assignments[i]
                );

            switch (i)
            {
            case 0:
            case 2:

                checkSummary(
                    summary,
                    5,
                    150,
                    10,
                    50
                );

                break;

            case 1:

                checkSummary(
                    summary,
                    3,
                    260,
                    0,
                    255
                );

                break;

            case 3:

                checkSummary(
                    summary,
                    0,
                    0,
                    0,
                    0
                );

                break;
            }
        }

        waitUntil(
            [&]()
            {
                return fixture.tp
                    .getStatistics()
                    .sentResults == 4;
            },
            "Worker result statistics timed out"
        );

        checkResult(
            fixture.tp.stop(),
            "TP shutdown failed"
        );

        const WorkerProcessingStatistics statistics =
            fixture.tp.getStatistics();

        check(
            statistics.receivedAssignments == 4 &&
            statistics.processedAssignments == 4 &&
            statistics.sentResults == 4 &&
            statistics.lastError == 0,
            "Incorrect worker processing counters"
        );

        check(
            statistics.lastRequestId == 103 &&
            statistics.lastAttemptId == 1,
            "Incorrect last assignment metadata"
        );

        check(
            statistics.totalBytesSent ==
            4ULL * RESULT_MESSAGE_SIZE,
            "Incorrect total RESULT byte count"
        );

        std::cout
            << "       Processed assignments: "
            << statistics.processedAssignments
            << "\n"

            << "       Sent results: "
            << statistics.sentResults
            << "\n"

            << "       Total RESULT bytes: "
            << statistics.totalBytesSent
            << "\n";

        std::cout
            << "[PASS] Worker multiple assignment processing test\n";
    }

    void testInvalidAssignment()
    {
        ProcessingFixture fixture;

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        const uint8_t data[] =
        {
            10, 20, 30
        };

        const AssignPayload invalid =
            makeAssignment(
                101,
                0,
                Priority::HIGH,
                data,
                sizeof(data)
            );

        sendChecked(
            fixture.connection.server,
            invalid
        );

        waitForStop(fixture);

        const WorkerProcessingStatistics statistics =
            fixture.tp.getStatistics();

        check(
            statistics.receivedAssignments == 1 &&
            statistics.processedAssignments == 0 &&
            statistics.sentResults == 0 &&
            statistics.lastError ==
            ERROR_INVALID_DATA,
            "Invalid assignment was processed"
        );

        check(
            fixture.tp.stop() ==
            ERROR_INVALID_DATA,
            "TP did not preserve its processing error"
        );

        std::cout
            << "[PASS] Worker invalid assignment rejection test\n";
    }

    void testUnexpectedMessage()
    {
        ProcessingFixture fixture;

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        HeartbeatPayload heartbeat;

        sendChecked(
            fixture.connection.server,
            heartbeat
        );

        waitForStop(fixture);

        const WorkerProcessingStatistics statistics =
            fixture.tp.getStatistics();

        check(
            statistics.receivedAssignments == 0 &&
            statistics.processedAssignments == 0 &&
            statistics.sentResults == 0 &&
            statistics.lastError ==
            ERROR_INVALID_DATA,
            "Unexpected protocol message was accepted"
        );

        check(
            fixture.tp.stop() ==
            ERROR_INVALID_DATA,
            "Unexpected message error was not preserved"
        );

        std::cout
            << "[PASS] Worker unexpected message rejection test\n";
    }

    void testPeerDisconnection()
    {
        ProcessingFixture fixture;

        checkResult(
            fixture.tp.start(),
            "TP startup failed"
        );

        check(
            shutdown(
                fixture.connection.server,
                SD_SEND
            ) == 0,
            "Peer shutdown failed"
        );

        waitForStop(fixture);

        const WorkerProcessingStatistics statistics =
            fixture.tp.getStatistics();

        check(
            !statistics.running &&
            statistics.peerClosed &&
            statistics.lastError == 0,
            "Peer disconnection was not handled"
        );

        checkResult(
            fixture.tp.stop(),
            "TP cleanup after disconnection failed"
        );

        std::cout
            << "[PASS] Worker peer disconnection test\n";
    }

    void testResultSendFailure()
    {
        ProcessingFixture fixture;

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

        const uint8_t data[] =
        {
            10, 20, 30
        };

        const AssignPayload assignment =
            makeAssignment(
                101,
                1,
                Priority::HIGH,
                data,
                sizeof(data)
            );

        sendChecked(
            fixture.connection.server,
            assignment
        );

        waitForStop(fixture);

        const WorkerProcessingStatistics statistics =
            fixture.tp.getStatistics();

        check(
            !statistics.running &&
            statistics.receivedAssignments == 1 &&
            statistics.processedAssignments == 1 &&
            statistics.sentResults == 0 &&
            statistics.totalBytesSent == 0 &&
            statistics.lastError != 0,
            "RESULT transport failure was not handled"
        );

        check(
            fixture.tp.stop() ==
            statistics.lastError,
            "RESULT sending error was not preserved"
        );

        std::cout
            << "[PASS] Worker RESULT send failure test\n";
    }

    void testInvalidSocket()
    {
        SendLock sendLock;

        WorkerProcessingThread tp(
            INVALID_SOCKET,
            sendLock.lock
        );

        check(
            tp.start() == WSAENOTSOCK,
            "Invalid socket was accepted"
        );

        check(
            !tp.getStatistics().running,
            "Invalid TP became active"
        );

        checkResult(
            tp.stop(),
            "Invalid TP cleanup failed"
        );

        std::cout
            << "[PASS] Worker invalid socket test\n";
    }
}

// Runs all worker processing thread tests.
void runWorkerProcessingThreadTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testIdleLifecycle();

    testMultipleAssignments();

    testInvalidAssignment();

    testUnexpectedMessage();

    testPeerDisconnection();

    testResultSendFailure();

    testInvalidSocket();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All worker processing thread tests passed.\n";
}