
#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "DispatcherThread.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr SOCKET USER_SOCKET =
        static_cast<SOCKET>(100);

    constexpr uint64_t USER_SESSION = 1;

    const uint8_t TEST_DATA[] =
    {
        10, 20, 30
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

    uint64_t submitRequest(
        RequestRegistry& registry,
        uint64_t clientRequestId,
        Priority priority)
    {
        RequestPayload payload;

        payload.clientRequestId =
            clientRequestId;

        payload.priority =
            priority;

        payload.data =
            TEST_DATA;

        payload.dataSize =
            static_cast<uint32_t>(
                sizeof(TEST_DATA)
                );

        uint64_t requestId = 0;

        checkResult(
            registry.submit(
                USER_SOCKET,
                USER_SESSION,
                payload,
                requestId),
            "Request submission failed"
        );

        check(
            requestId != 0,
            "Invalid generated request ID"
        );

        return requestId;
    }

    uint64_t registerWorker(
        WorkerRegistry& registry,
        uint64_t workerId,
        SOCKET socketHandle)
    {
        uint64_t sessionId = 0;

        checkResult(
            registry.registerWorker(
                workerId,
                socketHandle,
                GetTickCount64(),
                sessionId),
            "Worker registration failed"
        );

        check(
            sessionId != 0,
            "Invalid generated session ID"
        );

        return sessionId;
    }

    RegisteredRequestInfo getRequest(
        RequestRegistry& registry,
        uint64_t requestId)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(
                requestId,
                information),
            "Request record not found"
        );

        return information;
    }

    WorkerEntry getWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        WorkerEntry information;

        check(
            registry.getWorker(
                workerId,
                information),
            "Worker record not found"
        );

        return information;
    }

    // Checks and restores semaphore signals.
    // Only called after the dispatcher thread has stopped.
    void checkSemaphore(
        HANDLE semaphore,
        LONG expected)
    {
        check(
            semaphore != nullptr,
            "Invalid semaphore"
        );

        for (LONG i = 0; i < expected; ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore,
                    0
                ) == WAIT_OBJECT_0,
                "Too few semaphore signals"
            );
        }

        check(
            WaitForSingleObject(
                semaphore,
                0
            ) == WAIT_TIMEOUT,
            "Too many semaphore signals"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    expected,
                    nullptr
                ) != 0,
                "Semaphore restoration failed"
            );
        }
    }

    void waitForAssignments(
        DispatcherThread& dispatcher,
        uint64_t expected)
    {
        waitUntil(
            [&]()
            {
                const DispatcherStatistics statistics =
                    dispatcher.getStatistics();

                check(
                    statistics.lastError == 0,
                    "Dispatcher reported a fatal error"
                );

                return statistics
                    .successfulAssignments >= expected;
            },
            "Dispatcher assignment timed out"
        );
    }

    void receiveAssignment(
        SOCKET socketHandle,
        MessageReceiver& receiver,
        uint64_t expectedRequestId,
        uint64_t expectedAttemptId,
        Priority expectedPriority)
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
                    "ASSIGN reception failed"
                );

                return false;
            },
            "ASSIGN reception timed out"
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
            MessageType::ASSIGN &&
            header.version ==
            Constants::PROTOCOL_VERSION,
            "Invalid ASSIGN header"
        );

        check(
            header.length ==
            Constants::ASSIGN_FIXED_SIZE +
            sizeof(TEST_DATA),
            "Incorrect ASSIGN payload size"
        );

        AssignPayload payload;

        check(
            PayloadCodec::deserializeAssign(
                data,
                header.length,
                payload),
            "ASSIGN deserialization failed"
        );

        check(
            payload.lbRequestId ==
            expectedRequestId &&
            payload.attemptId ==
            expectedAttemptId &&
            payload.priority ==
            expectedPriority,
            "Incorrect ASSIGN metadata"
        );

        check(
            payload.dataSize ==
            sizeof(TEST_DATA) &&
            payload.data != nullptr &&
            std::memcmp(
                payload.data,
                TEST_DATA,
                sizeof(TEST_DATA)
            ) == 0,
            "Received assignment data mismatch"
        );

        check(
            receiver.consumeMessage(),
            "ASSIGN consumption failed"
        );
    }

    void releaseTestWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        const WorkerEntry worker =
            getWorker(
                registry,
                workerId
            );

        WorkerReservation reservation;

        reservation.workerId =
            worker.workerId;

        reservation.sessionId =
            worker.sessionId;

        reservation.requestId =
            worker.currentRequestId;

        reservation.reservationId =
            worker.currentReservationId;

        checkResult(
            registry.releaseReservation(
                reservation),
            "Test worker release failed"
        );
    }

    // Tests an idle dispatcher and repeated stop operations.
    void testIdleThread()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        DispatcherThread dispatcher(
            requests,
            workers
        );

        check(
            !dispatcher.getStatistics().running,
            "Dispatcher is initially running"
        );

        checkResult(
            dispatcher.stop(),
            "Stopping an inactive dispatcher failed"
        );

        checkResult(
            dispatcher.start(),
            "Dispatcher startup failed"
        );

        check(
            dispatcher.start() == WSAEALREADY,
            "Dispatcher was started twice"
        );

        waitUntil(
            [&]()
            {
                return dispatcher
                    .getStatistics()
                    .requestWaits > 0;
            },
            "Dispatcher did not wait for requests"
        );

        check(
            dispatcher.getStatistics().running,
            "Idle dispatcher stopped unexpectedly"
        );

        checkResult(
            dispatcher.stop(),
            "Idle dispatcher stop failed"
        );

        const DispatcherStatistics statistics =
            dispatcher.getStatistics();

        check(
            !statistics.running &&
            statistics.lastError == 0 &&
            statistics.successfulAssignments == 0 &&
            statistics.requestWaits > 0 &&
            statistics.workerWaits == 0,
            "Incorrect idle dispatcher statistics"
        );

        checkResult(
            dispatcher.stop(),
            "Repeated dispatcher stop failed"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            0
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        std::cout
            << "[PASS] Idle dispatcher thread lifecycle test\n";
    }

    // Tests both orders of request and worker arrival.
    void testResourceArrival(
        bool requestFirst)
    {
        TcpPair connection;

        RequestRegistry requests;

        WorkerRegistry workers;

        DispatcherThread dispatcher(
            requests,
            workers
        );

        uint64_t requestId = 0;

        if (requestFirst)
        {
            requestId =
                submitRequest(
                    requests,
                    1,
                    Priority::HIGH
                );
        }
        else
        {
            registerWorker(
                workers,
                7,
                connection.server
            );
        }

        checkResult(
            dispatcher.start(),
            "Dispatcher startup failed"
        );

        waitUntil(
            [&]()
            {
                const DispatcherStatistics statistics =
                    dispatcher.getStatistics();

                return requestFirst
                    ? statistics.workerWaits > 0
                    : statistics.requestWaits > 0;
            },
            "Dispatcher did not wait for missing resource"
        );

        if (requestFirst)
        {
            registerWorker(
                workers,
                7,
                connection.server
            );
        }
        else
        {
            requestId =
                submitRequest(
                    requests,
                    1,
                    Priority::HIGH
                );
        }

        waitForAssignments(
            dispatcher,
            1
        );

        MessageReceiver receiver;

        receiveAssignment(
            connection.client,
            receiver,
            requestId,
            1,
            Priority::HIGH
        );

        checkResult(
            dispatcher.stop(),
            "Dispatcher stop failed"
        );

        const RegisteredRequestInfo request =
            getRequest(
                requests,
                requestId
            );

        const WorkerEntry worker =
            getWorker(
                workers,
                7
            );

        const DispatcherStatistics statistics =
            dispatcher.getStatistics();

        check(
            request.status ==
            RequestStatus::IN_PROGRESS &&
            request.attemptId == 1 &&
            request.assignedWorkerId == 7,
            "Incorrect assigned request state"
        );

        check(
            worker.status ==
            WorkerStatus::BUSY &&
            worker.currentRequestId == requestId,
            "Incorrect assigned worker state"
        );

        check(
            !statistics.running &&
            statistics.successfulAssignments == 1 &&
            statistics.retryCycles == 0 &&
            statistics.lastError == 0,
            "Incorrect dispatcher assignment statistics"
        );

        check(
            statistics.totalBytesSent ==
            Constants::HEADER_SIZE +
            Constants::ASSIGN_FIXED_SIZE +
            sizeof(TEST_DATA),
            "Incorrect dispatcher byte statistics"
        );

        check(
            requests.getQueueSize(
                Priority::HIGH
            ) == 0 &&
            workers.getFreeWorkerCount() == 0,
            "Assigned resources remained available"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            0
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        if (requestFirst)
        {
            std::cout
                << "[PASS] Dispatcher waits for worker test\n";
        }
        else
        {
            std::cout
                << "[PASS] Dispatcher waits for request test\n";
        }
    }

    // Tests normal restart and preserved scheduler state.
    void testRestart()
    {
        TcpPair connection;

        RequestRegistry requests;

        WorkerRegistry workers;

        DispatcherThread dispatcher(
            requests,
            workers
        );

        const uint64_t firstId =
            submitRequest(
                requests,
                1,
                Priority::HIGH
            );

        const uint64_t secondId =
            submitRequest(
                requests,
                2,
                Priority::HIGH
            );

        submitRequest(
            requests,
            3,
            Priority::LOW
        );

        registerWorker(
            workers,
            7,
            connection.server
        );

        checkResult(
            dispatcher.start(),
            "First dispatcher startup failed"
        );

        waitForAssignments(
            dispatcher,
            1
        );

        MessageReceiver receiver;

        receiveAssignment(
            connection.client,
            receiver,
            firstId,
            1,
            Priority::HIGH
        );

        checkResult(
            dispatcher.stop(),
            "First dispatcher stop failed"
        );

        const DispatcherStatistics first =
            dispatcher.getStatistics();

        check(
            first.successfulAssignments == 1 &&
            first.highCount == 1 &&
            first.mediumCount == 0 &&
            !first.running,
            "Incorrect first run statistics"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            2
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        // Simulate completion of worker processing.
        releaseTestWorker(
            workers,
            7
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            1
        );

        checkResult(
            dispatcher.start(),
            "Dispatcher restart failed"
        );

        waitForAssignments(
            dispatcher,
            1
        );

        receiveAssignment(
            connection.client,
            receiver,
            secondId,
            1,
            Priority::HIGH
        );

        checkResult(
            dispatcher.stop(),
            "Second dispatcher stop failed"
        );

        const DispatcherStatistics second =
            dispatcher.getStatistics();

        check(
            second.successfulAssignments == 1 &&
            second.highCount == 2 &&
            second.mediumCount == 0 &&
            !second.running,
            "Dispatcher restart lost scheduler state"
        );

        check(
            requests.getQueueSize(
                Priority::LOW
            ) == 1,
            "Pending LOW request was lost"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        std::cout
            << "       HIGH counter before restart: "
            << first.highCount << "\n";

        std::cout
            << "       HIGH counter after restart: "
            << second.highCount << "\n";

        std::cout
            << "[PASS] Dispatcher thread restart test\n";
    }

    // Tests automatic recovery after a failed ASSIGN send.
    void testAutomaticRetry()
    {
        TcpPair failedConnection;

        TcpPair replacementConnection;

        RequestRegistry requests;

        WorkerRegistry workers;

        DispatcherThread dispatcher(
            requests,
            workers
        );

        const uint64_t requestId =
            submitRequest(
                requests,
                1,
                Priority::HIGH
            );

        submitRequest(
            requests,
            2,
            Priority::LOW
        );

        registerWorker(
            workers,
            7,
            failedConnection.server
        );

        registerWorker(
            workers,
            9,
            replacementConnection.server
        );

        check(
            shutdown(
                failedConnection.server,
                SD_SEND
            ) == 0,
            "Test socket shutdown failed"
        );

        checkResult(
            dispatcher.start(),
            "Dispatcher startup failed"
        );

        waitForAssignments(
            dispatcher,
            1
        );

        MessageReceiver receiver;

        receiveAssignment(
            replacementConnection.client,
            receiver,
            requestId,
            2,
            Priority::HIGH
        );

        checkResult(
            dispatcher.stop(),
            "Dispatcher stop failed"
        );

        const RegisteredRequestInfo request =
            getRequest(
                requests,
                requestId
            );

        const WorkerEntry failed =
            getWorker(
                workers,
                7
            );

        const WorkerEntry replacement =
            getWorker(
                workers,
                9
            );

        const DispatcherStatistics statistics =
            dispatcher.getStatistics();

        check(
            request.status ==
            RequestStatus::IN_PROGRESS &&
            request.attemptId == 2 &&
            request.assignedWorkerId == 9,
            "Incorrect retried request state"
        );

        check(
            failed.status ==
            WorkerStatus::DEAD &&
            failed.currentRequestId == 0,
            "Failed worker remained active"
        );

        check(
            replacement.status ==
            WorkerStatus::BUSY &&
            replacement.currentRequestId == requestId,
            "Replacement worker state is incorrect"
        );

        check(
            statistics.retryCycles == 1 &&
            statistics.successfulAssignments == 1 &&
            statistics.highCount == 1 &&
            statistics.lastError == 0,
            "Incorrect automatic retry statistics"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        std::cout
            << "       Retry cycles: "
            << statistics.retryCycles << "\n";

        std::cout
            << "       Successful assignments: "
            << statistics.successfulAssignments
            << "\n";

        std::cout
            << "[PASS] Dispatcher thread automatic retry test\n";
    }

    // Tests termination after a fatal registry inconsistency.
    void testFatalError()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        DispatcherThread dispatcher(
            requests,
            workers
        );

        // Deliberately inject an invalid semaphore signal.
        // This is fault injection in an isolated test registry.
        check(
            ReleaseSemaphore(
                requests.getRequestsSemaphore(),
                1,
                nullptr
            ) != 0,
            "Fatal error injection failed"
        );

        checkResult(
            dispatcher.start(),
            "Dispatcher startup failed"
        );

        waitUntil(
            [&]()
            {
                const DispatcherStatistics statistics =
                    dispatcher.getStatistics();

                return !statistics.running &&
                    statistics.lastError != 0;
            },
            "Dispatcher did not stop after a fatal error"
        );

        const DispatcherStatistics statistics =
            dispatcher.getStatistics();

        check(
            statistics.lastError ==
            ERROR_INVALID_DATA &&
            statistics.successfulAssignments == 0 &&
            statistics.lastResult.status ==
            DispatchStatus::Fatal,
            "Incorrect fatal dispatcher statistics"
        );

        check(
            requests.getFatalError() ==
            ERROR_INVALID_DATA,
            "Registry fatal error was not recorded"
        );

        check(
            dispatcher.stop() ==
            ERROR_INVALID_DATA,
            "Dispatcher stop did not return the fatal error"
        );

        check(
            dispatcher.start() ==
            ERROR_INVALID_DATA,
            "Dispatcher restarted after a fatal error"
        );

        std::cout
            << "[PASS] Dispatcher thread fatal error test\n";
    }

    // Tests invalid dispatcher thread configuration.
    void testInvalidConfiguration()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        DispatcherThread dispatcher(
            requests,
            workers
        );

        check(
            dispatcher.start(0) ==
            WSAEINVAL,
            "Zero send timeout was accepted"
        );

        check(
            dispatcher.start(INFINITE) ==
            WSAEINVAL,
            "Infinite send timeout was accepted"
        );

        check(
            !dispatcher.getStatistics().running,
            "Invalid startup created a running thread"
        );

        WorkerRegistry invalidWorkers(0);

        DispatcherThread invalidDispatcher(
            requests,
            invalidWorkers
        );

        check(
            invalidDispatcher.start() ==
            WSAEINVAL,
            "Invalid worker registry was accepted"
        );

        RequestRegistry invalidRequests(0);

        DispatcherThread secondInvalid(
            invalidRequests,
            workers
        );

        check(
            secondInvalid.start() ==
            WSAEINVAL,
            "Invalid request registry was accepted"
        );

        checkResult(
            dispatcher.stop(),
            "Inactive dispatcher cleanup failed"
        );

        std::cout
            << "[PASS] Invalid dispatcher thread configuration test\n";
    }
}

// Runs all dispatcher thread tests.
void runDispatcherThreadTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testIdleThread();

    testResourceArrival(true);

    testResourceArrival(false);

    testRestart();

    testAutomaticRetry();

    testFatalError();

    testInvalidConfiguration();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All dispatcher thread tests passed.\n";
}
