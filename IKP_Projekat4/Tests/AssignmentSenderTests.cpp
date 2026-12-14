
#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "AssignmentSender.h"
#include "WorkerRegistry.h"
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
    constexpr uint64_t REQUEST_ID = 101;

    const uint8_t TEST_DATA[] =
    {
        10, 20, 30, 40, 50
    };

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
                "Client socket creation failed"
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
                "Socket acceptance failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(
                    server,
                    true),
                "Server non-blocking setup failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(
                    client,
                    true),
                "Client non-blocking setup failed"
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

    // Registers and reserves a real worker connection.
    WorkerReservation reserveConnection(
        WorkerRegistry& registry,
        SOCKET socketHandle)
    {
        uint64_t sessionId = 0;

        checkResult(
            registry.registerWorker(
                WORKER_ID,
                socketHandle,
                GetTickCount64(),
                sessionId),
            "Worker registration failed"
        );

        WorkerReservation reservation;

        checkResult(
            registry.reserveFreeWorker(
                REQUEST_ID,
                reservation),
            "Worker reservation failed"
        );

        check(
            reservation.workerId == WORKER_ID &&
            reservation.sessionId == sessionId &&
            reservation.requestId == REQUEST_ID,
            "Incorrect worker reservation"
        );

        return reservation;
    }

    // Creates a valid assignment payload.
    AssignPayload createAssignment()
    {
        AssignPayload payload;

        payload.lbRequestId = REQUEST_ID;

        payload.attemptId = 1;

        payload.priority = Priority::HIGH;

        payload.data = TEST_DATA;

        payload.dataSize =
            static_cast<uint32_t>(
                sizeof(TEST_DATA)
                );

        return payload;
    }

    // Waits for a complete message and verifies its contents.
    void receiveAssignment(
        SOCKET socketHandle,
        const AssignPayload& expected)
    {
        MessageReceiver receiver;

        const uint64_t started =
            GetTickCount64();

        while (true)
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
                break;
            }

            check(
                status ==
                ReceiveStatus::WouldBlock,
                "ASSIGN reception failed"
            );

            const uint64_t elapsed =
                GetTickCount64() - started;

            check(
                elapsed < TEST_TIMEOUT_MS,
                "ASSIGN reception timed out"
            );

            const DWORD remaining =
                TEST_TIMEOUT_MS -
                static_cast<DWORD>(elapsed);

            fd_set readSet;

            FD_ZERO(&readSet);

            FD_SET(socketHandle, &readSet);

            timeval timeout = {};

            timeout.tv_sec =
                static_cast<long>(
                    remaining / 1000
                    );

            timeout.tv_usec =
                static_cast<long>(
                    (remaining % 1000) * 1000
                    );

            check(
                select(
                    0,
                    &readSet,
                    nullptr,
                    nullptr,
                    &timeout
                ) == 1,
                "ASSIGN socket readiness failed"
            );
        }

        MessageHeader header = {};

        const uint8_t* data = nullptr;

        check(
            receiver.getMessage(
                header,
                data),
            "Received message is unavailable"
        );

        check(
            header.type ==
            MessageType::ASSIGN,
            "Incorrect received message type"
        );

        check(
            header.version ==
            Constants::PROTOCOL_VERSION,
            "Incorrect protocol version"
        );

        check(
            header.length ==
            Constants::ASSIGN_FIXED_SIZE +
            expected.dataSize,
            "Incorrect ASSIGN payload length"
        );

        AssignPayload received;

        check(
            PayloadCodec::deserializeAssign(
                data,
                header.length,
                received),
            "ASSIGN deserialization failed"
        );

        check(
            received.lbRequestId ==
            expected.lbRequestId &&
            received.attemptId ==
            expected.attemptId &&
            received.priority ==
            expected.priority &&
            received.dataSize ==
            expected.dataSize,
            "Incorrect received assignment metadata"
        );

        if (expected.dataSize > 0)
        {
            check(
                received.data != nullptr &&
                std::memcmp(
                    received.data,
                    expected.data,
                    expected.dataSize
                ) == 0,
                "Received assignment data mismatch"
            );
        }

        check(
            receiver.consumeMessage(),
            "ASSIGN consumption failed"
        );
    }

    // Verifies that no message has been sent to a socket.
    void expectNoMessage(SOCKET socketHandle)
    {
        MessageReceiver receiver;

        int socketError = 0;

        check(
            receiver.receive(
                socketHandle,
                socketError
            ) == ReceiveStatus::WouldBlock,
            "Unexpected message was received"
        );
    }

    // Tests successful protected ASSIGN delivery.
    void testSuccessfulSend()
    {
        TcpPair connection;

        WorkerRegistry registry;

        const WorkerReservation reservation =
            reserveConnection(
                registry,
                connection.server
            );

        AssignmentSender sender;

        check(
            !sender.isActive(),
            "Sender is initially active"
        );

        const AssignPayload payload =
            createAssignment();

        const AssignmentSendResult inactive =
            sender.send(payload);

        check(
            inactive.error == WSAENOTSOCK &&
            inactive.bytesSent == 0 &&
            !inactive.transportFailed,
            "Inactive sender accepted a message"
        );

        checkResult(
            sender.acquire(
                registry,
                reservation),
            "Sender acquisition failed"
        );

        check(
            sender.isActive(),
            "Sender is not active"
        );

        check(
            sender.acquire(
                registry,
                reservation
            ) == WSAEALREADY,
            "Sender was acquired twice"
        );

        const AssignmentSendResult result =
            sender.send(payload);

        checkResult(
            result.error,
            "ASSIGN send failed"
        );

        check(
            !result.transportFailed &&
            result.shutdownError == 0,
            "Successful send reported a transport failure"
        );

        check(
            result.bytesSent ==
            Constants::HEADER_SIZE +
            Constants::ASSIGN_FIXED_SIZE +
            payload.dataSize,
            "Incorrect sent byte count"
        );

        receiveAssignment(
            connection.client,
            payload
        );

        const AssignmentSendResult repeated =
            sender.send(payload);

        check(
            repeated.error == WSAEALREADY &&
            repeated.bytesSent == 0 &&
            !repeated.transportFailed,
            "Repeated ASSIGN send was accepted"
        );

        expectNoMessage(connection.client);

        sender.release();

        check(
            !sender.isActive(),
            "Sender release failed"
        );

        WorkerEntry worker;

        check(
            registry.getWorker(
                WORKER_ID,
                worker),
            "Worker record was lost"
        );

        check(
            worker.status == WorkerStatus::BUSY &&
            worker.currentRequestId == REQUEST_ID,
            "Sender release modified worker assignment"
        );

        checkResult(
            registry.releaseReservation(
                reservation),
            "Worker reservation cleanup failed"
        );

        std::cout
            << "       ASSIGN bytes sent: "
            << result.bytesSent << "\n";

        std::cout
            << "[PASS] Protected ASSIGN send test\n";
    }

    // Verifies rejection without accessing the TCP stream.
    void expectInvalidPayload(
        AssignmentSender& sender,
        const AssignPayload& payload,
        uint32_t timeoutMs = 2000)
    {
        const AssignmentSendResult result =
            sender.send(
                payload,
                timeoutMs
            );

        check(
            result.error == WSAEINVAL &&
            result.bytesSent == 0 &&
            !result.transportFailed &&
            result.shutdownError == 0,
            "Invalid assignment payload was accepted"
        );

        check(
            sender.isActive(),
            "Invalid payload released the sender"
        );
    }

    // Tests payload validation and recovery.
    void testInvalidPayload()
    {
        TcpPair connection;

        WorkerRegistry registry;

        const WorkerReservation reservation =
            reserveConnection(
                registry,
                connection.server
            );

        AssignmentSender sender;

        checkResult(
            sender.acquire(
                registry,
                reservation),
            "Sender acquisition failed"
        );

        const AssignPayload valid =
            createAssignment();

        AssignPayload invalid = valid;

        invalid.lbRequestId = 0;

        expectInvalidPayload(
            sender,
            invalid
        );

        invalid = valid;

        ++invalid.lbRequestId;

        expectInvalidPayload(
            sender,
            invalid
        );

        invalid = valid;

        invalid.attemptId = 0;

        expectInvalidPayload(
            sender,
            invalid
        );

        invalid = valid;

        invalid.priority =
            static_cast<Priority>(99);

        expectInvalidPayload(
            sender,
            invalid
        );

        invalid = valid;

        invalid.dataSize =
            Constants::MAX_REQUEST_DATA_SIZE + 1;

        expectInvalidPayload(
            sender,
            invalid
        );

        invalid = valid;

        invalid.data = nullptr;

        expectInvalidPayload(
            sender,
            invalid
        );

        expectInvalidPayload(
            sender,
            valid,
            0
        );

        expectNoMessage(connection.client);

        const AssignmentSendResult result =
            sender.send(valid);

        checkResult(
            result.error,
            "Valid payload was rejected after invalid payloads"
        );

        receiveAssignment(
            connection.client,
            valid
        );

        sender.release();

        checkResult(
            registry.releaseReservation(
                reservation),
            "Worker reservation cleanup failed"
        );

        std::cout
            << "[PASS] ASSIGN payload validation test\n";
    }

    // Tests delivery of an assignment with no application data.
    void testEmptyData()
    {
        TcpPair connection;

        WorkerRegistry registry;

        const WorkerReservation reservation =
            reserveConnection(
                registry,
                connection.server
            );

        const AssignPayload original =
            createAssignment();

        AssignPayload payload = original;

        payload.data = nullptr;

        payload.dataSize = 0;

        {
            AssignmentSender sender;

            checkResult(
                sender.acquire(
                    registry,
                    reservation),
                "Sender acquisition failed"
            );

            const AssignmentSendResult result =
                sender.send(payload);

            checkResult(
                result.error,
                "Empty ASSIGN send failed"
            );

            check(
                result.bytesSent ==
                Constants::HEADER_SIZE +
                Constants::ASSIGN_FIXED_SIZE,
                "Incorrect empty ASSIGN size"
            );

            receiveAssignment(
                connection.client,
                payload
            );
        }

        checkResult(
            registry.releaseReservation(
                reservation),
            "Automatic sender release failed"
        );

        std::cout
            << "[PASS] Empty ASSIGN data test\n";
    }

    // Tests rejection of an outdated worker session.
    void testStaleReservation()
    {
        TcpPair oldConnection;

        TcpPair newConnection;

        WorkerRegistry registry;

        const WorkerReservation oldReservation =
            reserveConnection(
                registry,
                oldConnection.server
            );

        WorkerEntry previous;

        check(
            registry.markDead(
                WORKER_ID,
                oldReservation.sessionId,
                previous),
            "Old session invalidation failed"
        );

        checkResult(
            SocketUtils::closeSocket(
                oldConnection.server),
            "Old connection cleanup failed"
        );

        const WorkerReservation newReservation =
            reserveConnection(
                registry,
                newConnection.server
            );

        check(
            oldReservation.sessionId !=
            newReservation.sessionId,
            "Worker session identifier was reused"
        );

        AssignmentSender sender;

        check(
            sender.acquire(
                registry,
                oldReservation
            ) == WSAEINVAL,
            "Stale reservation acquired the sender"
        );

        check(
            !sender.isActive(),
            "Stale reservation activated the sender"
        );

        const AssignPayload payload =
            createAssignment();

        const AssignmentSendResult rejected =
            sender.send(payload);

        check(
            rejected.error == WSAENOTSOCK &&
            rejected.bytesSent == 0,
            "Stale sender transmitted a message"
        );

        expectNoMessage(
            newConnection.client
        );

        checkResult(
            sender.acquire(
                registry,
                newReservation),
            "Replacement session acquisition failed"
        );

        const AssignmentSendResult result =
            sender.send(payload);

        checkResult(
            result.error,
            "Replacement session send failed"
        );

        receiveAssignment(
            newConnection.client,
            payload
        );

        sender.release();

        checkResult(
            registry.releaseReservation(
                newReservation),
            "Replacement reservation cleanup failed"
        );

        std::cout
            << "[PASS] Stale ASSIGN reservation test\n";
    }

    // Tests a real socket transport failure.
    void testTransportFailure()
    {
        TcpPair connection;

        WorkerRegistry registry;

        const WorkerReservation reservation =
            reserveConnection(
                registry,
                connection.server
            );

        // Make the socket unable to send.
        check(
            shutdown(
                connection.server,
                SD_SEND
            ) == 0,
            "Test socket shutdown failed"
        );

        AssignmentSender sender;

        checkResult(
            sender.acquire(
                registry,
                reservation),
            "Sender acquisition failed"
        );

        const AssignPayload payload =
            createAssignment();

        const AssignmentSendResult result =
            sender.send(payload);

        check(
            result.error != 0 &&
            result.transportFailed,
            "Transport failure was not reported"
        );

        check(
            result.bytesSent == 0,
            "Disabled socket transmitted data"
        );

        check(
            sender.isActive(),
            "Transport failure released socket protection"
        );

        const AssignmentSendResult repeated =
            sender.send(payload);

        check(
            repeated.error == WSAEALREADY &&
            repeated.bytesSent == 0,
            "Failed message was transmitted again"
        );

        sender.release();

        // Simulate the future dispatcher recovery operation.
        WorkerEntry previous;

        check(
            registry.markDead(
                reservation.workerId,
                reservation.sessionId,
                previous),
            "Failed worker invalidation failed"
        );

        checkResult(
            SocketUtils::closeSocket(
                connection.server),
            "Failed connection cleanup failed"
        );

        check(
            registry.getActiveWorkerCount() == 0 &&
            registry.getFreeWorkerCount() == 0,
            "Failed worker remained available"
        );

        std::cout
            << "[PASS] ASSIGN transport failure test\n";
    }

    // Simulates a receiver closing a worker connection.
    struct CloseThreadContext
    {
        WorkerRegistry* registry = nullptr;

        WorkerReservation reservation;

        SOCKET* socketHandle = nullptr;

        HANDLE startedEvent = nullptr;

        int result = WSAEINVAL;
    };

    unsigned __stdcall closeThread(
        void* parameter)
    {
        CloseThreadContext* context =
            static_cast<CloseThreadContext*>(
                parameter
                );

        if (!SetEvent(
            context->startedEvent))
        {
            context->result =
                static_cast<int>(GetLastError());

            return 0;
        }

        WorkerEntry previous;

        if (!context->registry->markDead(
            context->reservation.workerId,
            context->reservation.sessionId,
            previous))
        {
            context->result = WSAEINVAL;

            return 0;
        }

        context->result =
            SocketUtils::closeSocket(
                *context->socketHandle
            );

        return 0;
    }

    // Tests real TCP delivery during a concurrent close attempt.
    void testConcurrentClose()
    {
        TcpPair connection;

        WorkerRegistry registry;

        const WorkerReservation reservation =
            reserveConnection(
                registry,
                connection.server
            );

        AssignmentSender sender;

        checkResult(
            sender.acquire(
                registry,
                reservation),
            "Protected sender acquisition failed"
        );

        CloseThreadContext context;

        context.registry = &registry;

        context.reservation = reservation;

        context.socketHandle =
            &connection.server;

        context.startedEvent =
            CreateEventW(
                nullptr,
                TRUE,
                FALSE,
                nullptr
            );

        check(
            context.startedEvent != nullptr,
            "Close event creation failed"
        );

        const uintptr_t handle =
            _beginthreadex(
                nullptr,
                0,
                closeThread,
                &context,
                0,
                nullptr
            );

        check(
            handle != 0,
            "Close thread creation failed"
        );

        HANDLE thread =
            reinterpret_cast<HANDLE>(handle);

        check(
            WaitForSingleObject(
                context.startedEvent,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Close thread did not start"
        );

        check(
            WaitForSingleObject(
                thread,
                100
            ) == WAIT_TIMEOUT,
            "Connection closed during protected access"
        );

        const AssignPayload payload =
            createAssignment();

        const AssignmentSendResult result =
            sender.send(payload);

        checkResult(
            result.error,
            "Concurrent close interrupted ASSIGN"
        );

        receiveAssignment(
            connection.client,
            payload
        );

        sender.release();

        check(
            WaitForSingleObject(
                thread,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Close thread did not finish"
        );

        checkResult(
            context.result,
            "Concurrent connection cleanup failed"
        );

        check(
            connection.server == INVALID_SOCKET,
            "Server socket remained open"
        );

        check(
            registry.getActiveWorkerCount() == 0,
            "Closed worker remained active"
        );

        CloseHandle(thread);

        CloseHandle(context.startedEvent);

        std::cout
            << "[PASS] Concurrent ASSIGN and socket close test\n";
    }
}

// Runs all protected assignment sender tests.
void runAssignmentSenderTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testSuccessfulSend();

    testInvalidPayload();

    testEmptyData();

    testStaleReservation();

    testTransportFailure();

    testConcurrentClose();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All assignment sender tests passed.\n";
}
