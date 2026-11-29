
#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "Dispatcher.h"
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

        payload.priority = priority;

        payload.data = TEST_DATA;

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
            "Invalid worker session ID"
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

    void receiveAssignment(
        SOCKET socketHandle,
        MessageReceiver& receiver,
        const DispatchResult& expected)
    {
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
                "ASSIGN readiness failed"
            );
        }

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
            expected.lbRequestId &&
            payload.attemptId ==
            expected.attemptId &&
            payload.priority ==
            expected.priority,
            "Incorrect received assignment metadata"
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
            "Received application data mismatch"
        );

        check(
            receiver.consumeMessage(),
            "ASSIGN consumption failed"
        );
    }

    // Simulates worker availability after processing.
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

    void testEmptyDispatcher()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
            requests,
            workers
        );

        const DispatchResult empty =
            dispatcher.dispatchOnce();

        check(
            empty.status ==
            DispatchStatus::Idle &&
            empty.error ==
            WSAEWOULDBLOCK,
            "Empty dispatcher did not become idle"
        );

        registerWorker(
            workers,
            1,
            static_cast<SOCKET>(200)
        );

        const DispatchResult noRequests =
            dispatcher.dispatchOnce();

        check(
            noRequests.status ==
            DispatchStatus::Idle,
            "Dispatcher accepted a missing request"
        );

        check(
            workers.getFreeWorkerCount() == 1,
            "Idle dispatcher reserved a worker"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            0
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            1
        );

        std::cout
            << "[PASS] Empty dispatcher test\n";
    }

    void testNoAvailableWorker()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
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

        for (int i = 0; i < 3; ++i)
        {
            const DispatchResult result =
                dispatcher.dispatchOnce();

            check(
                result.status ==
                DispatchStatus::Idle &&
                result.error ==
                WSAEWOULDBLOCK &&
                result.cleanupError == 0,
                "Dispatcher failed to handle missing workers"
            );

            checkSemaphore(
                requests.getRequestsSemaphore(),
                2
            );
        }

        const RegisteredRequestInfo request =
            getRequest(
                requests,
                requestId
            );

        check(
            request.status ==
            RequestStatus::QUEUED &&
            request.attemptId == 0 &&
            request.assignedWorkerId == 0,
            "Idle dispatch modified request metadata"
        );

        check(
            requests.getQueueSize(
                Priority::HIGH
            ) == 1 &&
            requests.getQueueSize(
                Priority::LOW
            ) == 1,
            "Idle dispatch lost queued requests"
        );

        check(
            dispatcher.getHighCount() == 0 &&
            dispatcher.getMediumCount() == 0,
            "Idle dispatch modified scheduler counters"
        );

        std::cout
            << "[PASS] No available worker test\n";
    }

    void testSuccessfulAssignment()
    {
        TcpPair connection;

        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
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

        const uint64_t sessionId =
            registerWorker(
                workers,
                7,
                connection.server
            );

        const DispatchResult result =
            dispatcher.dispatchOnce();

        check(
            result.status ==
            DispatchStatus::Assigned &&
            result.error == 0 &&
            result.cleanupError == 0 &&
            result.shutdownError == 0,
            "Dispatcher assignment failed"
        );

        check(
            result.lbRequestId == requestId &&
            result.workerId == 7 &&
            result.sessionId == sessionId &&
            result.attemptId == 1 &&
            result.priority == Priority::HIGH,
            "Incorrect dispatch result"
        );

        check(
            result.bytesSent ==
            Constants::HEADER_SIZE +
            Constants::ASSIGN_FIXED_SIZE +
            sizeof(TEST_DATA),
            "Incorrect ASSIGN byte count"
        );

        MessageReceiver receiver;

        receiveAssignment(
            connection.client,
            receiver,
            result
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
            worker.currentRequestId == requestId &&
            worker.currentReservationId != 0,
            "Incorrect assigned worker state"
        );

        check(
            requests.getQueueSize(
                Priority::HIGH
            ) == 0,
            "Assigned request remained queued"
        );

        check(
            workers.getFreeWorkerCount() == 0,
            "Assigned worker remained free"
        );

        check(
            dispatcher.getHighCount() == 1 &&
            dispatcher.getMediumCount() == 0,
            "Successful dispatch did not update counters"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        const DispatchResult busy =
            dispatcher.dispatchOnce();

        check(
            busy.status ==
            DispatchStatus::Idle,
            "BUSY worker accepted another assignment"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        std::cout
            << "       ASSIGN bytes sent: "
            << result.bytesSent << "\n";

        std::cout
            << "[PASS] Successful dispatcher assignment test\n";
    }

    void testStaleWorkerTokens()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
            requests,
            workers
        );

        const uint64_t requestId =
            submitRequest(
                requests,
                1,
                Priority::MEDIUM
            );

        const uint64_t sessionId =
            registerWorker(
                workers,
                7,
                static_cast<SOCKET>(200)
            );

        WorkerEntry previous;

        check(
            workers.markDead(
                7,
                sessionId,
                previous),
            "Worker invalidation failed"
        );

        check(
            workers.getFreeQueueSize() == 1,
            "Stale token is missing"
        );

        const DispatchResult result =
            dispatcher.dispatchOnce();

        check(
            result.status ==
            DispatchStatus::Idle &&
            result.cleanupError == 0,
            "Stale worker token prevented rollback"
        );

        check(
            workers.getFreeQueueSize() == 0 &&
            workers.getActiveWorkerCount() == 0,
            "Stale worker token was not removed"
        );

        const RegisteredRequestInfo request =
            getRequest(
                requests,
                requestId
            );

        check(
            request.status ==
            RequestStatus::QUEUED &&
            request.attemptId == 0,
            "Stale worker received a request"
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
            << "[PASS] Dispatcher stale worker token test\n";
    }

    void testFailedAssignmentAndRetry()
    {
        TcpPair failedConnection;

        TcpPair replacementConnection;

        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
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

        const uint64_t firstSession =
            registerWorker(
                workers,
                7,
                failedConnection.server
            );

        check(
            shutdown(
                failedConnection.server,
                SD_SEND
            ) == 0,
            "Test socket shutdown failed"
        );

        const DispatchResult failed =
            dispatcher.dispatchOnce();

        check(
            failed.status ==
            DispatchStatus::Retry &&
            failed.error != 0 &&
            failed.cleanupError == 0 &&
            failed.shutdownError == 0,
            "Transport failure recovery failed"
        );

        check(
            failed.lbRequestId == requestId &&
            failed.attemptId == 1 &&
            failed.workerId == 7 &&
            failed.bytesSent == 0,
            "Incorrect failed dispatch metadata"
        );

        const RegisteredRequestInfo queued =
            getRequest(
                requests,
                requestId
            );

        check(
            queued.status ==
            RequestStatus::QUEUED &&
            queued.attemptId == 1 &&
            queued.assignedWorkerId == 0,
            "Failed assignment was not requeued"
        );

        const WorkerEntry dead =
            getWorker(
                workers,
                7
            );

        check(
            dead.status ==
            WorkerStatus::DEAD &&
            dead.currentRequestId == 0 &&
            dead.currentReservationId == 0,
            "Failed worker remained available"
        );

        check(
            dispatcher.getHighCount() == 0 &&
            dispatcher.getMediumCount() == 0,
            "Failed dispatch changed scheduler counters"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            2
        );

        checkSemaphore(
            workers.getFreeWorkersSemaphore(),
            0
        );

        checkResult(
            SocketUtils::closeSocket(
                failedConnection.server),
            "Failed socket cleanup failed"
        );

        const uint64_t secondSession =
            registerWorker(
                workers,
                7,
                replacementConnection.server
            );

        check(
            firstSession != secondSession,
            "Worker session identifier was reused"
        );

        const DispatchResult retry =
            dispatcher.dispatchOnce();

        check(
            retry.status ==
            DispatchStatus::Assigned &&
            retry.error == 0 &&
            retry.lbRequestId == requestId &&
            retry.attemptId == 2 &&
            retry.sessionId == secondSession,
            "Request reassignment failed"
        );

        MessageReceiver receiver;

        receiveAssignment(
            replacementConnection.client,
            receiver,
            retry
        );

        const RegisteredRequestInfo reassigned =
            getRequest(
                requests,
                requestId
            );

        check(
            reassigned.status ==
            RequestStatus::IN_PROGRESS &&
            reassigned.attemptId == 2 &&
            reassigned.assignedWorkerId == 7,
            "Incorrect reassigned request metadata"
        );

        check(
            dispatcher.getHighCount() == 1 &&
            dispatcher.getMediumCount() == 0,
            "Retry did not update scheduler counters"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        std::cout
            << "       Failed attempt: "
            << failed.attemptId << "\n";

        std::cout
            << "       Successful retry: "
            << retry.attemptId << "\n";

        std::cout
            << "[PASS] Failed dispatcher assignment and retry test\n";
    }

    void testCompletePriorityCycle()
    {
        TcpPair connection;

        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
            requests,
            workers
        );

        uint64_t highIds[30] = {};

        uint64_t mediumIds[5] = {};

        uint64_t clientId = 1;

        for (int i = 0; i < 30; ++i)
        {
            highIds[i] =
                submitRequest(
                    requests,
                    clientId++,
                    Priority::HIGH
                );
        }

        for (int i = 0; i < 5; ++i)
        {
            mediumIds[i] =
                submitRequest(
                    requests,
                    clientId++,
                    Priority::MEDIUM
                );
        }

        const uint64_t lowId =
            submitRequest(
                requests,
                clientId++,
                Priority::LOW
            );

        registerWorker(
            workers,
            7,
            connection.server
        );

        MessageReceiver receiver;

        int high = 0;

        int medium = 0;

        int low = 0;

        for (int i = 1; i <= 36; ++i)
        {
            const DispatchResult result =
                dispatcher.dispatchOnce();

            check(
                result.status ==
                DispatchStatus::Assigned &&
                result.error == 0,
                "Priority cycle assignment failed"
            );

            const Priority expected =
                i == 36
                ? Priority::LOW
                : (i % 6 == 0
                    ? Priority::MEDIUM
                    : Priority::HIGH);

            check(
                result.priority == expected &&
                result.attemptId == 1,
                "Incorrect dispatcher priority sequence"
            );

            switch (result.priority)
            {
            case Priority::HIGH:
                check(
                    high < 30 &&
                    result.lbRequestId ==
                    highIds[high],
                    "HIGH FIFO ordering failed"
                );

                ++high;
                break;

            case Priority::MEDIUM:
                check(
                    medium < 5 &&
                    result.lbRequestId ==
                    mediumIds[medium],
                    "MEDIUM FIFO ordering failed"
                );

                ++medium;
                break;

            case Priority::LOW:
                check(
                    result.lbRequestId ==
                    lowId,
                    "Incorrect LOW request"
                );

                ++low;
                break;
            }

            receiveAssignment(
                connection.client,
                receiver,
                result
            );

            // Simulate worker availability only.
            // RESULT processing will be added in phase 10.
            releaseTestWorker(
                workers,
                7
            );

            checkSemaphore(
                requests.getRequestsSemaphore(),
                36 - i
            );

            checkSemaphore(
                workers.getFreeWorkersSemaphore(),
                1
            );
        }

        check(
            high == 30 &&
            medium == 5 &&
            low == 1,
            "Incorrect priority distribution"
        );

        check(
            requests.getQueueSize(
                Priority::HIGH
            ) == 0 &&
            requests.getQueueSize(
                Priority::MEDIUM
            ) == 0 &&
            requests.getQueueSize(
                Priority::LOW
            ) == 0,
            "Priority queues were not drained"
        );

        check(
            requests.size() == 36,
            "Dispatched request records were lost"
        );

        check(
            dispatcher.getHighCount() == 0 &&
            dispatcher.getMediumCount() == 0,
            "Final scheduler counters were not reset"
        );

        const DispatchResult empty =
            dispatcher.dispatchOnce();

        check(
            empty.status ==
            DispatchStatus::Idle,
            "Drained dispatcher did not become idle"
        );

        std::cout
            << "       HIGH: " << high
            << " | MEDIUM: " << medium
            << " | LOW: " << low << "\n";

        std::cout
            << "       Successful ASSIGN messages: 36\n";

        std::cout
            << "[PASS] Complete dispatcher priority cycle test\n";
    }

    void testInvalidDispatcher()
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        Dispatcher dispatcher(
            requests,
            workers
        );

        submitRequest(
            requests,
            1,
            Priority::HIGH
        );

        const DispatchResult invalidTimeout =
            dispatcher.dispatchOnce(0);

        check(
            invalidTimeout.status ==
            DispatchStatus::Fatal &&
            invalidTimeout.error ==
            WSAEINVAL,
            "Invalid timeout was accepted"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        WorkerRegistry invalidWorkers(0);

        Dispatcher invalidDispatcher(
            requests,
            invalidWorkers
        );

        const DispatchResult invalidRegistry =
            invalidDispatcher.dispatchOnce();

        check(
            invalidRegistry.status ==
            DispatchStatus::Fatal,
            "Invalid registry was accepted"
        );

        checkSemaphore(
            requests.getRequestsSemaphore(),
            1
        );

        std::cout
            << "[PASS] Invalid dispatcher configuration test\n";
    }
}

// Runs all dispatcher operation tests.
void runDispatcherTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testEmptyDispatcher();

    testNoAvailableWorker();

    testSuccessfulAssignment();

    testStaleWorkerTokens();

    testFailedAssignmentAndRetry();

    testCompletePriorityCycle();

    testInvalidDispatcher();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All dispatcher tests passed.\n";
}
