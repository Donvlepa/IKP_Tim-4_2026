#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>

#include "WorkerHeartbeatThread.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr uint32_t TEST_INTERVAL_MS = 50;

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

    // Owns a loopback TCP connection.
    struct TcpPair
    {
        SOCKET listener =
            INVALID_SOCKET;

        SOCKET client =
            INVALID_SOCKET;

        SOCKET server =
            INVALID_SOCKET;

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

    // Owns the shared worker send critical section.
    struct SendLock
    {
        CRITICAL_SECTION lock;

        SendLock()
        {
            InitializeCriticalSection(
                &lock
            );
        }

        ~SendLock()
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

    void waitForMessage(
        SOCKET socketHandle,
        MessageReceiver& receiver)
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
                    "Worker message reception failed"
                );

                return false;
            },
            "Worker message reception timed out"
        );
    }

    void receiveHeartbeat(
        SOCKET socketHandle,
        MessageReceiver& receiver)
    {
        waitForMessage(
            socketHandle,
            receiver
        );

        MessageHeader header = {};

        const uint8_t* payload = nullptr;

        check(
            receiver.getMessage(
                header,
                payload),
            "Heartbeat message unavailable"
        );

        check(
            header.type ==
            MessageType::HEARTBEAT &&

            header.version ==
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::HEARTBEAT_PAYLOAD_SIZE,
            "Incorrect heartbeat header"
        );

        check(
            receiver.consumeMessage(),
            "Heartbeat consumption failed"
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
            "Unexpected worker message"
        );
    }

    void checkSocketStillOwned(
        SOCKET socketHandle)
    {
        int socketType = 0;

        int optionLength =
            sizeof(socketType);

        check(
            getsockopt(
                socketHandle,
                SOL_SOCKET,
                SO_TYPE,
                reinterpret_cast<char*>(
                    &socketType
                    ),
                &optionLength
            ) == 0,
            "Heartbeat thread closed the borrowed socket"
        );

        check(
            socketType == SOCK_STREAM,
            "Incorrect borrowed socket type"
        );
    }

    void testHeartbeatLifecycle()
    {
        TcpPair connection;

        SendLock sendLock;

        WorkerHeartbeatThread thb(
            connection.client,
            sendLock.lock
        );

        const WorkerHeartbeatStatistics initial =
            thb.getStatistics();

        check(
            !initial.running &&

            initial.sentHeartbeats == 0 &&

            initial.totalBytesSent == 0 &&

            initial.lastHeartbeatAtMs == 0 &&

            initial.lastError == 0 &&

            initial.shutdownError == 0,
            "Incorrect initial heartbeat statistics"
        );

        checkResult(
            thb.stop(),
            "Inactive heartbeat stop failed"
        );

        // Use a long interval to test event-based shutdown.
        checkResult(
            thb.start(60000),
            "Heartbeat startup failed"
        );

        check(
            thb.getStatistics().running,
            "Heartbeat thread is not running"
        );

        check(
            thb.start() == WSAEALREADY,
            "Duplicate heartbeat startup accepted"
        );

        const uint64_t started =
            GetTickCount64();

        checkResult(
            thb.stop(),
            "Heartbeat shutdown failed"
        );

        const uint64_t elapsed =
            GetTickCount64() - started;

        check(
            elapsed < TEST_TIMEOUT_MS,
            "Heartbeat stop event did not interrupt waiting"
        );

        checkResult(
            thb.stop(),
            "Repeated heartbeat shutdown failed"
        );

        const WorkerHeartbeatStatistics final =
            thb.getStatistics();

        check(
            !final.running &&

            final.sentHeartbeats == 0 &&

            final.totalBytesSent == 0 &&

            final.lastHeartbeatAtMs == 0 &&

            final.lastError == 0 &&

            final.shutdownError == 0,
            "Incorrect stopped heartbeat statistics"
        );

        check(
            thb.start() == WSAEALREADY,
            "Heartbeat object restarted"
        );

        MessageReceiver receiver;

        checkNoMessage(
            connection.server,
            receiver
        );

        checkSocketStillOwned(
            connection.client
        );

        std::cout
            << "[PASS] Heartbeat thread lifecycle test\n";
    }

    void testPeriodicHeartbeats()
    {
        TcpPair connection;

        SendLock sendLock;

        WorkerHeartbeatThread thb(
            connection.client,
            sendLock.lock
        );

        const uint64_t started =
            GetTickCount64();

        checkResult(
            thb.start(),
            "Periodic heartbeat startup failed"
        );

        MessageReceiver receiver;

        receiveHeartbeat(
            connection.server,
            receiver
        );

        const uint64_t firstReceivedAt =
            GetTickCount64();

        receiveHeartbeat(
            connection.server,
            receiver
        );

        const uint64_t secondReceivedAt =
            GetTickCount64();

        check(
            firstReceivedAt - started >=
            Constants::HEARTBEAT_INTERVAL_MS - 100,

            "First heartbeat was sent too early"
        );

        check(
            secondReceivedAt - started >=
            2ULL *
            Constants::HEARTBEAT_INTERVAL_MS - 200,

            "Second heartbeat was sent too early"
        );

        waitUntil(
            [&]()
            {
                const WorkerHeartbeatStatistics statistics =
                    thb.getStatistics();

                checkResult(
                    statistics.lastError,
                    "Periodic heartbeat sending failed"
                );

                return statistics.sentHeartbeats >= 2;
            },
            "Heartbeat statistics timed out"
        );

        checkResult(
            thb.stop(),
            "Periodic heartbeat shutdown failed"
        );

        const WorkerHeartbeatStatistics statistics =
            thb.getStatistics();

        check(
            !statistics.running &&

            statistics.sentHeartbeats >= 2 &&

            statistics.totalBytesSent ==
            statistics.sentHeartbeats *
            HEARTBEAT_BYTES &&

            statistics.lastHeartbeatAtMs >=
            started &&

            statistics.lastError == 0 &&

            statistics.shutdownError == 0,
            "Incorrect periodic heartbeat statistics"
        );

        checkSocketStillOwned(
            connection.client
        );

        std::cout
            << "       Heartbeat interval: "
            << Constants::HEARTBEAT_INTERVAL_MS
            << " ms\n"

            << "       Received heartbeats: 2\n"

            << "       Received HEARTBEAT bytes: "
            << 2 * HEARTBEAT_BYTES
            << "\n"

            << "[PASS] Periodic heartbeat transmission test\n";
    }

    void testSharedSendLock()
    {
        TcpPair connection;

        SendLock sendLock;

        WorkerHeartbeatThread thb(
            connection.client,
            sendLock.lock
        );

        MessageReceiver receiver;

        // Hold the shared send lock before starting THB.
        EnterCriticalSection(
            &sendLock.lock
        );

        checkResult(
            thb.start(
                TEST_INTERVAL_MS),
            "Protected heartbeat startup failed"
        );

        Sleep(
            4 * TEST_INTERVAL_MS
        );

        check(
            thb.getStatistics()
            .sentHeartbeats == 0,
            "Heartbeat bypassed the shared send lock"
        );

        checkNoMessage(
            connection.server,
            receiver
        );

        // Simulate a RESULT transmission while
        // the heartbeat thread is waiting for CS_SEND.
        const uint8_t resultData[] =
        {
            10, 20, 30
        };

        ResultPayload result;

        result.lbRequestId = 1;

        result.attemptId = 1;

        result.result =
            resultData;

        result.resultSize =
            static_cast<uint32_t>(
                sizeof(resultData)
                );

        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                connection.client,
                result,
                bytesSent,
                TEST_TIMEOUT_MS),
            "Protected RESULT sending failed"
        );

        check(
            bytesSent ==
            Constants::HEADER_SIZE +
            Constants::RESULT_FIXED_SIZE +
            sizeof(resultData),
            "Incorrect RESULT transmission size"
        );

        LeaveCriticalSection(
            &sendLock.lock
        );

        // RESULT must arrive before HEARTBEAT.
        waitForMessage(
            connection.server,
            receiver
        );

        MessageHeader header = {};

        const uint8_t* payload = nullptr;

        check(
            receiver.getMessage(
                header,
                payload),
            "Protected RESULT unavailable"
        );

        check(
            header.type ==
            MessageType::RESULT &&

            header.version ==
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::RESULT_FIXED_SIZE +
            sizeof(resultData),
            "RESULT and HEARTBEAT frame ordering mismatch"
        );

        ResultPayload decoded;

        check(
            PayloadCodec::deserializeResult(
                payload,
                header.length,
                decoded),
            "Protected RESULT decoding failed"
        );

        check(
            decoded.lbRequestId == 1 &&

            decoded.attemptId == 1 &&

            decoded.resultSize ==
            sizeof(resultData) &&

            decoded.result != nullptr &&

            decoded.result[0] == 10 &&
            decoded.result[1] == 20 &&
            decoded.result[2] == 30,
            "Protected RESULT data was corrupted"
        );

        check(
            receiver.consumeMessage(),
            "Protected RESULT consumption failed"
        );

        receiveHeartbeat(
            connection.server,
            receiver
        );

        checkResult(
            thb.stop(),
            "Protected heartbeat shutdown failed"
        );

        const WorkerHeartbeatStatistics statistics =
            thb.getStatistics();

        check(
            statistics.sentHeartbeats >= 1 &&

            statistics.totalBytesSent ==
            statistics.sentHeartbeats *
            HEARTBEAT_BYTES &&

            statistics.lastError == 0,
            "Incorrect protected heartbeat statistics"
        );

        std::cout
            << "[PASS] Shared heartbeat send lock test\n";
    }

    void testHeartbeatSendFailure()
    {
        TcpPair connection;

        SendLock sendLock;

        WorkerHeartbeatThread thb(
            connection.client,
            sendLock.lock
        );

        // Force the next heartbeat send to fail.
        check(
            shutdown(
                connection.client,
                SD_SEND
            ) == 0,
            "Send shutdown failed"
        );

        checkResult(
            thb.start(
                TEST_INTERVAL_MS),
            "Heartbeat failure test startup failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !thb.getStatistics().running;
            },
            "Heartbeat did not stop after send failure"
        );

        const WorkerHeartbeatStatistics statistics =
            thb.getStatistics();

        check(
            statistics.sentHeartbeats == 0 &&

            statistics.totalBytesSent == 0 &&

            statistics.lastHeartbeatAtMs == 0 &&

            statistics.lastError != 0,
            "Heartbeat send failure was not recorded"
        );

        const int expectedError =
            statistics.shutdownError != 0
            ? statistics.shutdownError
            : statistics.lastError;

        check(
            thb.stop() == expectedError,
            "Heartbeat failure was not preserved"
        );

        check(
            thb.start() == WSAEALREADY,
            "Failed heartbeat object restarted"
        );

        checkSocketStillOwned(
            connection.client
        );

        std::cout
            << "[PASS] Heartbeat send failure test\n";
    }

    void testInvalidConfiguration()
    {
        SendLock sendLock;

        {
            WorkerHeartbeatThread invalid(
                INVALID_SOCKET,
                sendLock.lock
            );

            check(
                invalid.start() == WSAENOTSOCK,
                "Invalid heartbeat socket accepted"
            );

            check(
                !invalid.getStatistics().running,
                "Invalid heartbeat thread is running"
            );

            checkResult(
                invalid.stop(),
                "Invalid heartbeat cleanup failed"
            );
        }

        TcpPair connection;

        WorkerHeartbeatThread thb(
            connection.client,
            sendLock.lock
        );

        check(
            thb.start(0) == WSAEINVAL,
            "Zero heartbeat interval accepted"
        );

        check(
            thb.start(INFINITE) == WSAEINVAL,
            "Infinite heartbeat interval accepted"
        );

        check(
            thb.start(
                TEST_INTERVAL_MS,
                0
            ) == WSAEINVAL,
            "Zero heartbeat send timeout accepted"
        );

        check(
            thb.start(
                TEST_INTERVAL_MS,
                INFINITE
            ) == WSAEINVAL,
            "Infinite heartbeat send timeout accepted"
        );

        check(
            !thb.getStatistics().running,
            "Invalid configuration started heartbeat thread"
        );

        checkResult(
            thb.start(
                TEST_INTERVAL_MS),
            "Valid heartbeat startup failed"
        );

        MessageReceiver receiver;

        receiveHeartbeat(
            connection.server,
            receiver
        );

        checkResult(
            thb.stop(),
            "Valid heartbeat shutdown failed"
        );

        check(
            thb.getStatistics().sentHeartbeats >= 1,
            "Valid heartbeat was not recorded"
        );

        std::cout
            << "[PASS] Invalid heartbeat configuration test\n";
    }
}

// Runs all worker heartbeat thread tests.
void runWorkerHeartbeatThreadTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testHeartbeatLifecycle();

    testPeriodicHeartbeats();

    testSharedSendLock();

    testHeartbeatSendFailure();

    testInvalidConfiguration();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All worker heartbeat thread tests passed.\n";
}