
#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "WinsockContext.h"
#include "TcpClient.h"
#include "ConnectionHandoff.h"
#include "TurReceiver.h"
#include "TwrReceiver.h"
#include "DispatcherThread.h"
#include "RequestRegistry.h"
#include "WorkerRegistry.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr const char* LOCAL_ADDRESS =
        "127.0.0.1";

    constexpr DWORD TEST_TIMEOUT_MS = 10000;

    constexpr uint8_t TEST_DATA[] =
    {
        10, 20, 30, 40
    };

    constexpr uint32_t MESSAGE_SIZE =
        Constants::HEADER_SIZE +
        Constants::ASSIGN_FIXED_SIZE +
        sizeof(TEST_DATA);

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

    // Owns all integrated load balancer components.
    struct DispatcherSystem
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        ConnectionHandoff handoff;

        TurReceiver tur;

        TwrReceiver twr;

        DispatcherThread td;

        DispatcherSystem()
            : tur(handoff, requests),
            twr(handoff, workers),
            td(requests, workers)
        {
        }

        ~DispatcherSystem()
        {
            td.stop();

            tur.stop();

            handoff.seal();

            twr.stop();
        }
    };

    void checkHealth(
        DispatcherSystem& system)
    {
        checkResult(
            system.tur.getStatistics().lastError,
            "TUR reported an internal error"
        );

        checkResult(
            system.twr.getStatistics().lastError,
            "TWR reported an internal error"
        );

        checkResult(
            system.td.getStatistics().lastError,
            "TD reported an internal error"
        );

        checkResult(
            system.requests.getFatalError(),
            "Request Registry reported an error"
        );

        checkResult(
            system.workers.getFatalError(),
            "Worker Registry reported an error"
        );
    }

    template<typename Predicate>
    void waitUntil(
        DispatcherSystem& system,
        Predicate predicate,
        const char* message)
    {
        const uint64_t started =
            GetTickCount64();

        while (true)
        {
            checkHealth(system);

            if (predicate())
            {
                return;
            }

            check(
                GetTickCount64() - started <
                TEST_TIMEOUT_MS,
                message
            );

            Sleep(5);
        }
    }

    void startReceivers(
        DispatcherSystem& system)
    {
        check(
            system.requests.isValid() &&
            system.workers.isValid(),
            "Invalid shared registries"
        );

        checkResult(
            system.twr.start(),
            "TWR startup failed"
        );

        checkResult(
            system.tur.start(
                LOCAL_ADDRESS,
                0),
            "TUR startup failed"
        );

        check(
            system.tur.getPort() != 0,
            "Invalid listener port"
        );
    }

    void startDispatcher(
        DispatcherSystem& system)
    {
        checkResult(
            system.td.start(),
            "TD startup failed"
        );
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

    void stopSystem(
        DispatcherSystem& system)
    {
        checkResult(
            system.td.stop(),
            "TD shutdown failed"
        );

        checkResult(
            system.tur.stop(),
            "TUR shutdown failed"
        );

        system.handoff.seal();

        checkResult(
            system.twr.stop(),
            "TWR shutdown failed"
        );

        check(
            system.handoff.isEmpty(),
            "Connection handoff is not empty"
        );

        check(
            !system.td.getStatistics().running,
            "TD remained running"
        );

        const TurStatistics tur =
            system.tur.getStatistics();

        const TwrStatistics twr =
            system.twr.getStatistics();

        check(
            tur.activeUsers == 0 &&
            tur.pendingConnections == 0,
            "TUR retained connections"
        );

        check(
            twr.activeWorkers == 0,
            "TWR retained connections"
        );

        check(
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeWorkerCount() == 0,
            "Registry retained active workers"
        );

        const std::size_t queuedRequests =
            system.requests.getQueueSize(
                Priority::HIGH) +

            system.requests.getQueueSize(
                Priority::MEDIUM) +

            system.requests.getQueueSize(
                Priority::LOW);

        checkSemaphore(
            system.requests.getRequestsSemaphore(),
            static_cast<LONG>(queuedRequests)
        );

        checkSemaphore(
            system.workers.getFreeWorkersSemaphore(),
            static_cast<LONG>(
                system.workers.getFreeQueueSize()
                )
        );

        checkHealth(system);
    }

    // Sends a complete protocol message.
    template<typename Payload>
    void sendChecked(
        TcpClient& client,
        const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                client.getSocket(),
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

    void connectUser(
        DispatcherSystem& system,
        TcpClient& client)
    {
        checkResult(
            client.connectTo(
                LOCAL_ADDRESS,
                system.tur.getPort()),
            "User connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(
            client,
            registration
        );
    }

    WorkerEntry getWorker(
        DispatcherSystem& system,
        uint64_t workerId)
    {
        WorkerEntry worker;

        check(
            system.workers.getWorker(
                workerId,
                worker),
            "Worker record not found"
        );

        return worker;
    }

    RegisteredRequestInfo getRequest(
        DispatcherSystem& system,
        uint64_t requestId)
    {
        RegisteredRequestInfo request;

        check(
            system.requests.getRequest(
                requestId,
                request),
            "Request record not found"
        );

        return request;
    }

    uint64_t connectWorker(
        DispatcherSystem& system,
        TcpClient& client,
        uint64_t workerId,
        uint64_t previousSession = 0)
    {
        checkResult(
            client.connectTo(
                LOCAL_ADDRESS,
                system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;

        registration.workerId =
            workerId;

        sendChecked(
            client,
            registration
        );

        uint64_t sessionId = 0;

        waitUntil(
            system,
            [&]()
            {
                WorkerEntry worker;

                TwrWorkerInfo information;

                if (!system.workers.getWorker(
                    workerId,
                    worker))
                {
                    return false;
                }

                if (worker.sessionId == 0 ||
                    worker.sessionId == previousSession ||
                    worker.status == WorkerStatus::DEAD)
                {
                    return false;
                }

                if (!system.twr.getWorker(
                    workerId,
                    information))
                {
                    return false;
                }

                if (information.sessionId !=
                    worker.sessionId)
                {
                    return false;
                }

                sessionId =
                    worker.sessionId;

                return true;
            },
            "Worker registration timed out"
        );

        return sessionId;
    }

    void sendRequest(
        TcpClient& client,
        uint64_t clientRequestId,
        Priority priority)
    {
        RequestPayload request;

        request.clientRequestId =
            clientRequestId;

        request.priority =
            priority;

        request.data =
            TEST_DATA;

        request.dataSize =
            static_cast<uint32_t>(
                sizeof(TEST_DATA)
                );

        sendChecked(
            client,
            request
        );
    }

    void waitForAcceptedRequests(
        DispatcherSystem& system,
        uint64_t expected)
    {
        waitUntil(
            system,
            [&]()
            {
                return system.tur
                    .getStatistics()
                    .observedRequests == expected;
            },
            "User request registration timed out"
        );
    }

    void waitForAssignments(
        DispatcherSystem& system,
        uint64_t expected)
    {
        waitUntil(
            system,
            [&]()
            {
                return system.td
                    .getStatistics()
                    .successfulAssignments >= expected;
            },
            "Dispatcher assignment timed out"
        );
    }

    // Receives and validates an assignment sent by TD.
    uint64_t receiveAssignment(
        DispatcherSystem& system,
        TcpClient& client,
        MessageReceiver& receiver,
        uint64_t workerId,
        uint64_t expectedClientRequestId,
        Priority expectedPriority)
    {
        waitUntil(
            system,
            [&]()
            {
                int socketError = 0;

                const ReceiveStatus status =
                    receiver.receive(
                        client.getSocket(),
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
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::ASSIGN_FIXED_SIZE +
            sizeof(TEST_DATA),
            "Incorrect ASSIGN header"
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
            payload.lbRequestId != 0 &&
            payload.attemptId == 1 &&
            payload.priority == expectedPriority,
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
            "Incorrect ASSIGN application data"
        );

        const RegisteredRequestInfo request =
            getRequest(
                system,
                payload.lbRequestId
            );

        check(
            request.clientRequestId ==
            expectedClientRequestId &&

            request.priority ==
            expectedPriority &&

            request.status ==
            RequestStatus::IN_PROGRESS &&

            request.attemptId ==
            payload.attemptId &&

            request.assignedWorkerId ==
            workerId &&

            request.userConnected &&
            !request.responseSent,
            "Incorrect Request Registry state"
        );

        const WorkerEntry worker =
            getWorker(
                system,
                workerId
            );

        check(
            worker.status ==
            WorkerStatus::BUSY &&

            worker.currentRequestId ==
            payload.lbRequestId &&

            worker.currentReservationId != 0,
            "Incorrect Worker Registry state"
        );

        const uint64_t requestId =
            payload.lbRequestId;

        check(
            receiver.consumeMessage(),
            "ASSIGN consumption failed"
        );

        return requestId;
    }

    // Simulates worker completion without implementing phase 10.
    void releaseTestWorker(
        DispatcherSystem& system,
        uint64_t workerId)
    {
        const WorkerEntry worker =
            getWorker(
                system,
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
            system.workers.releaseReservation(
                reservation),
            "Test worker release failed"
        );
    }

    void sendDiagnosticResult(
        DispatcherSystem& system,
        TcpClient& worker,
        uint64_t workerId,
        uint64_t requestId,
        uint64_t expectedCount)
    {
        HeartbeatPayload heartbeat;

        sendChecked(
            worker,
            heartbeat
        );

        ResultPayload result;

        result.lbRequestId =
            requestId;

        result.attemptId = 1;

        result.result =
            TEST_DATA;

        result.resultSize =
            static_cast<uint32_t>(
                sizeof(TEST_DATA)
                );

        sendChecked(
            worker,
            result
        );

        waitUntil(
            system,
            [&]()
            {
                const TwrStatistics statistics =
                    system.twr.getStatistics();

                return
                    statistics.observedHeartbeats >=
                    expectedCount &&

                    statistics.observedResults >=
                    expectedCount;
            },
            "Worker messages were not observed"
        );

        TwrWorkerInfo information;

        check(
            system.twr.getWorker(
                workerId,
                information),
            "Worker diagnostics unavailable"
        );

        check(
            information.lastLbRequestId ==
            requestId &&

            information.lastAttemptId == 1,
            "Incorrect observed RESULT metadata"
        );
    }

    // Tests complete TUR-TWR-TD priority scheduling.
    void testIntegratedPriorityCycle()
    {
        DispatcherSystem system;

        TcpClient user;

        TcpClient worker;

        startReceivers(system);

        connectUser(
            system,
            user
        );

        connectWorker(
            system,
            worker,
            7
        );

        // Queue all requests before enabling the dispatcher.
        for (uint64_t id = 1; id <= 30; ++id)
        {
            sendRequest(
                user,
                id,
                Priority::HIGH
            );
        }

        for (uint64_t id = 31; id <= 35; ++id)
        {
            sendRequest(
                user,
                id,
                Priority::MEDIUM
            );
        }

        sendRequest(
            user,
            36,
            Priority::LOW
        );

        waitForAcceptedRequests(
            system,
            36
        );

        check(
            system.requests.getQueueSize(
                Priority::HIGH) == 30 &&

            system.requests.getQueueSize(
                Priority::MEDIUM) == 5 &&

            system.requests.getQueueSize(
                Priority::LOW) == 1,
            "Incorrect initial priority queues"
        );

        startDispatcher(system);

        MessageReceiver receiver;

        uint64_t nextHighId = 1;

        uint64_t nextMediumId = 31;

        int high = 0;

        int medium = 0;

        int low = 0;

        for (uint64_t i = 1; i <= 36; ++i)
        {
            Priority priority;

            uint64_t clientId = 0;

            if (i == 36)
            {
                priority = Priority::LOW;

                clientId = 36;

                ++low;
            }
            else if (i % 6 == 0)
            {
                priority = Priority::MEDIUM;

                clientId = nextMediumId++;

                ++medium;
            }
            else
            {
                priority = Priority::HIGH;

                clientId = nextHighId++;

                ++high;
            }

            waitForAssignments(
                system,
                i
            );

            const uint64_t requestId =
                receiveAssignment(
                    system,
                    worker,
                    receiver,
                    7,
                    clientId,
                    priority
                );

            sendDiagnosticResult(
                system,
                worker,
                7,
                requestId,
                i
            );

            // Worker release is simulated until phase 10.
            if (i < 36)
            {
                releaseTestWorker(
                    system,
                    7
                );
            }
        }

        stopSystem(system);

        const DispatcherStatistics statistics =
            system.td.getStatistics();

        check(
            high == 30 &&
            medium == 5 &&
            low == 1,
            "Incorrect integrated priority distribution"
        );

        check(
            statistics.successfulAssignments == 36 &&
            statistics.retryCycles == 0 &&
            statistics.highCount == 0 &&
            statistics.mediumCount == 0,
            "Incorrect final dispatcher statistics"
        );

        check(
            statistics.totalBytesSent ==
            36ULL * MESSAGE_SIZE,
            "Incorrect total ASSIGN byte count"
        );

        check(
            system.requests.size() == 36 &&

            system.requests.getQueueSize(
                Priority::HIGH) == 0 &&

            system.requests.getQueueSize(
                Priority::MEDIUM) == 0 &&

            system.requests.getQueueSize(
                Priority::LOW) == 0,
            "Priority queues were not fully dispatched"
        );

        check(
            system.tur.getStatistics()
            .observedRequests == 36 &&

            system.twr.getStatistics()
            .observedHeartbeats == 36 &&

            system.twr.getStatistics()
            .observedResults == 36,
            "Incorrect receiver message counts"
        );

        std::cout
            << "       HIGH: " << high
            << " | MEDIUM: " << medium
            << " | LOW: " << low << "\n";

        std::cout
            << "       Accepted REQUEST messages: 36\n"
            << "       Successful ASSIGN messages: 36\n"
            << "       Observed HEARTBEAT messages: 36\n"
            << "       Observed RESULT messages: 36\n";

        std::cout
            << "       Total ASSIGN bytes: "
            << statistics.totalBytesSent << "\n";

        std::cout
            << "[PASS] Integrated dispatcher priority cycle test\n";
    }

    // Tests assignment distribution across three workers.
    void testMultipleWorkers()
    {
        DispatcherSystem system;

        TcpClient user;

        TcpClient worker1;

        TcpClient worker2;

        TcpClient worker3;

        startReceivers(system);

        connectUser(
            system,
            user
        );

        connectWorker(
            system,
            worker1,
            1
        );

        connectWorker(
            system,
            worker2,
            2
        );

        connectWorker(
            system,
            worker3,
            3
        );

        sendRequest(
            user,
            1,
            Priority::HIGH
        );

        sendRequest(
            user,
            2,
            Priority::HIGH
        );

        sendRequest(
            user,
            3,
            Priority::MEDIUM
        );

        sendRequest(
            user,
            4,
            Priority::LOW
        );

        waitForAcceptedRequests(
            system,
            4
        );

        startDispatcher(system);

        waitForAssignments(
            system,
            3
        );

        MessageReceiver receiver1;

        MessageReceiver receiver2;

        MessageReceiver receiver3;

        const uint64_t first =
            receiveAssignment(
                system,
                worker1,
                receiver1,
                1,
                1,
                Priority::HIGH
            );

        const uint64_t second =
            receiveAssignment(
                system,
                worker2,
                receiver2,
                2,
                2,
                Priority::HIGH
            );

        const uint64_t third =
            receiveAssignment(
                system,
                worker3,
                receiver3,
                3,
                3,
                Priority::MEDIUM
            );

        check(
            first != second &&
            first != third &&
            second != third,
            "Duplicate worker assignment detected"
        );

        waitUntil(
            system,
            [&]()
            {
                return system.td
                    .getStatistics()
                    .workerWaits > 0;
            },
            "Dispatcher did not wait for a free worker"
        );

        check(
            system.workers.getActiveWorkerCount() == 3 &&
            system.workers.getFreeWorkerCount() == 0,
            "BUSY worker count is incorrect"
        );

        check(
            system.requests.getQueueSize(
                Priority::LOW) == 1,
            "Pending LOW request was lost"
        );

        check(
            system.td.getStatistics()
            .successfulAssignments == 3,
            "BUSY worker received an extra assignment"
        );

        releaseTestWorker(
            system,
            1
        );

        waitForAssignments(
            system,
            4
        );

        const uint64_t fourth =
            receiveAssignment(
                system,
                worker1,
                receiver1,
                1,
                4,
                Priority::LOW
            );

        check(
            fourth != first &&
            fourth != second &&
            fourth != third,
            "Repeated request assignment detected"
        );

        stopSystem(system);

        check(
            system.td.getStatistics()
            .successfulAssignments == 4,
            "Incorrect final assignment count"
        );

        check(
            system.requests.size() == 4 &&

            system.requests.getQueueSize(
                Priority::HIGH) == 0 &&

            system.requests.getQueueSize(
                Priority::MEDIUM) == 0 &&

            system.requests.getQueueSize(
                Priority::LOW) == 0,
            "Requests were not fully dispatched"
        );

        std::cout
            << "       Registered workers: 3\n"
            << "       Successful assignments: 4\n";

        std::cout
            << "[PASS] Integrated multiple worker dispatch test\n";
    }

    // Tests physical closure of an invalidated session.
    void testInvalidatedSession()
    {
        DispatcherSystem system;

        TcpClient user;

        TcpClient oldWorker;

        TcpClient replacementWorker;

        startReceivers(system);

        startDispatcher(system);

        connectUser(
            system,
            user
        );

        const uint64_t oldSession =
            connectWorker(
                system,
                oldWorker,
                7
            );

        // Invalidate a live connection without sending
        // a heartbeat or closing its socket from this thread.
        WorkerEntry previous;

        check(
            system.workers.markDead(
                7,
                oldSession,
                previous),
            "Worker invalidation failed"
        );

        check(
            previous.status ==
            WorkerStatus::FREE,
            "Unexpected invalidated worker state"
        );

        waitUntil(
            system,
            [&]()
            {
                const TwrStatistics statistics =
                    system.twr.getStatistics();

                return statistics.activeWorkers == 0 &&
                    statistics.disconnectedWorkers == 1;
            },
            "TWR did not close the invalidated session"
        );

        // Verify that the remote TCP endpoint is closed.
        waitUntil(
            system,
            [&]()
            {
                char byte = 0;

                const int received =
                    recv(
                        oldWorker.getSocket(),
                        &byte,
                        1,
                        0
                    );

                if (received == 0)
                {
                    return true;
                }

                check(
                    received == SOCKET_ERROR,
                    "Unexpected data on invalidated connection"
                );

                const int error =
                    WSAGetLastError();

                if (error == WSAECONNRESET ||
                    error == WSAECONNABORTED)
                {
                    return true;
                }

                check(
                    error == WSAEWOULDBLOCK,
                    "Unexpected socket receive error"
                );

                return false;
            },
            "Invalidated TCP socket remained open"
        );

        checkResult(
            oldWorker.disconnect(),
            "Old worker cleanup failed"
        );

        // Queue a request while no active worker is available.
        sendRequest(
            user,
            1,
            Priority::MEDIUM
        );

        waitForAcceptedRequests(
            system,
            1
        );

        waitUntil(
            system,
            [&]()
            {
                return system.td
                    .getStatistics()
                    .workerWaits > 0 &&

                    system.workers.getFreeQueueSize() == 0;
            },
            "Dispatcher did not discard stale tokens"
        );

        const uint64_t newSession =
            connectWorker(
                system,
                replacementWorker,
                7,
                oldSession
            );

        check(
            newSession != oldSession,
            "Worker session identifier was reused"
        );

        waitForAssignments(
            system,
            1
        );

        MessageReceiver receiver;

        receiveAssignment(
            system,
            replacementWorker,
            receiver,
            7,
            1,
            Priority::MEDIUM
        );

        check(
            getWorker(system, 7).sessionId ==
            newSession,
            "Old connection modified the replacement session"
        );

        stopSystem(system);

        check(
            system.td.getStatistics()
            .successfulAssignments == 1,
            "Replacement session assignment failed"
        );

        check(
            system.twr.getStatistics()
            .registeredWorkers == 2,

            "Incorrect registered session count"
        );

        check(
            system.workers.size() == 1,
            "Worker replacement created a duplicate record"
        );

        std::cout
            << "       Old session: "
            << oldSession << "\n";

        std::cout
            << "       New session: "
            << newSession << "\n";

        std::cout
            << "       Invalidated TCP connection closed\n";

        std::cout
            << "[PASS] Integrated worker session invalidation test\n";
    }
}

// Runs all dispatcher system integration tests.
void runDispatcherSystemIntegrationTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testIntegratedPriorityCycle();

    testMultipleWorkers();

    testInvalidatedSession();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All dispatcher system integration tests passed.\n";
}
