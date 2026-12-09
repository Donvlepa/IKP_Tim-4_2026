#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "Queue.h"
#include "WinsockContext.h"
#include "TcpClient.h"
#include "ConnectionHandoff.h"
#include "TurReceiver.h"
#include "TwrReceiver.h"
#include "WorkerRegistry.h"
#include "RequestRegistry.h"
#include "DispatcherThread.h"
#include "ResponseThread.h"
#include "UserResponseReceiver.h"
#include "RequestProcessor.h"
#include "PayloadCodec.h"
#include "MessageIO.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 10000;

    constexpr uint64_t WORKER_ID = 7;

    constexpr uint64_t CLIENT_REQUEST_ID = 101;

    constexpr uint8_t REQUEST_DATA[] =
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

    void checkSignals(
        HANDLE semaphore,
        std::size_t expected)
    {
        check(
            semaphore != nullptr,
            "Semaphore unavailable"
        );

        for (std::size_t i = 0; i < expected; ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore,
                    0
                ) == WAIT_OBJECT_0,
                "Missing semaphore signal"
            );
        }

        check(
            WaitForSingleObject(
                semaphore,
                0
            ) == WAIT_TIMEOUT,
            "Unexpected semaphore signal"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    static_cast<LONG>(expected),
                    nullptr
                ) != FALSE,
                "Semaphore restoration failed"
            );
        }
    }

    uint64_t registerWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        uint64_t sessionId = 0;

        checkResult(
            registry.registerWorker(
                workerId,
                static_cast<SOCKET>(100 + workerId),
                1000,
                sessionId),
            "Worker registration failed"
        );

        check(
            sessionId != 0,
            "Invalid worker session identifier"
        );

        return sessionId;
    }

    void markDead(
        WorkerRegistry& registry,
        uint64_t workerId,
        uint64_t sessionId)
    {
        WorkerEntry previous;

        check(
            registry.markDead(
                workerId,
                sessionId,
                previous),
            "Worker invalidation failed"
        );
    }

    void testQueueSelectiveRemoval()
    {
        Queue<int> queue;

        check(
            queue.removeIf(
                [](int)
                {
                    return true;
                }
            ) == 0,
            "Empty queue removal failed"
        );

        for (int value = 1; value <= 7; ++value)
        {
            check(
                queue.enqueue(value),
                "Queue insertion failed"
            );
        }

        const std::size_t removed =
            queue.removeIf(
                [](int value)
                {
                    return value % 2 != 0;
                }
            );

        check(
            removed == 4 &&
            queue.size() == 3,
            "Incorrect selective removal count"
        );

        int value = 0;

        check(
            queue.peek(value) &&
            value == 2,
            "Queue head was corrupted"
        );

        check(
            queue.enqueue(8),
            "Queue tail insertion failed"
        );

        check(
            queue.enqueueFront(0),
            "Queue front insertion failed"
        );

        const int expected[] =
        {
            0, 2, 4, 6, 8
        };

        for (std::size_t i = 0; i < 5; ++i)
        {
            check(
                queue.dequeue(value) &&
                value == expected[i],
                "Queue order was corrupted"
            );
        }

        check(
            queue.isEmpty() &&
            queue.size() == 0,
            "Queue did not become empty"
        );

        check(
            queue.enqueue(10) &&
            queue.enqueue(20),
            "Queue reuse failed"
        );

        check(
            queue.removeIf(
                [](int)
                {
                    return true;
                }
            ) == 2,
            "Complete queue removal failed"
        );

        check(
            queue.isEmpty() &&
            queue.size() == 0 &&
            !queue.peek(value),
            "Queue retained removed elements"
        );

        check(
            queue.enqueue(30) &&
            queue.dequeue(value) &&
            value == 30 &&
            queue.isEmpty(),
            "Queue could not be reused after removal"
        );

        std::cout
            << "[PASS] Selective queue removal and FIFO preservation test\n";
    }

    void testStaleTokenCleanup()
    {
        WorkerRegistry registry(4, 4);

        const uint64_t firstSession =
            registerWorker(registry, 1);

        const uint64_t secondSession =
            registerWorker(registry, 2);

        const uint64_t thirdSession =
            registerWorker(registry, 3);

        const uint64_t fourthSession =
            registerWorker(registry, 4);

        markDead(
            registry,
            1,
            firstSession
        );

        markDead(
            registry,
            3,
            thirdSession
        );

        check(
            registry.size() == 4 &&

            registry.getActiveWorkerCount() == 2 &&

            registry.getFreeWorkerCount() == 2 &&

            registry.getFreeQueueSize() == 4,
            "Incorrect initial stale token state"
        );

        HANDLE semaphore =
            registry.getFreeWorkersSemaphore();

        checkSignals(semaphore, 4);

        // Simulate semaphore signals temporarily owned
        // by consumers that have not reached the queue.
        for (int i = 0; i < 3; ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore,
                    0
                ) == WAIT_OBJECT_0,
                "Could not reserve semaphore signal"
            );
        }

        std::size_t removed = 0;

        checkResult(
            registry.purgeStaleFreeWorkers(removed),
            "Partial stale token cleanup failed"
        );

        check(
            removed == 1 &&

            registry.getFreeQueueSize() == 3 &&

            registry.getFreeWorkerCount() == 2,
            "Cleanup consumed reserved semaphore signals"
        );

        checkSignals(semaphore, 0);

        check(
            ReleaseSemaphore(
                semaphore,
                3,
                nullptr
            ) != FALSE,
            "Reserved semaphore restoration failed"
        );

        checkSignals(semaphore, 3);

        checkResult(
            registry.purgeStaleFreeWorkers(removed),
            "Final stale token cleanup failed"
        );

        check(
            removed == 1 &&

            registry.getFreeQueueSize() == 2 &&

            registry.getActiveWorkerCount() == 2 &&

            registry.getFreeWorkerCount() == 2 &&

            registry.size() == 4,
            "Final stale token cleanup corrupted counters"
        );

        checkSignals(semaphore, 2);

        checkResult(
            registry.purgeStaleFreeWorkers(removed),
            "Repeated cleanup failed"
        );

        check(
            removed == 0,
            "Valid free worker token was removed"
        );

        WorkerReservation first;

        WorkerReservation second;

        checkResult(
            registry.reserveFreeWorker(101, first),
            "First worker reservation failed"
        );

        checkResult(
            registry.reserveFreeWorker(102, second),
            "Second worker reservation failed"
        );

        check(
            first.workerId == 2 &&

            first.sessionId == secondSession &&

            second.workerId == 4 &&

            second.sessionId == fourthSession,
            "Valid worker FIFO order was not preserved"
        );

        check(
            registry.getFreeQueueSize() == 0 &&

            registry.getFreeWorkerCount() == 0,
            "Worker reservations did not consume queue tokens"
        );

        checkSignals(semaphore, 0);

        checkResult(
            registry.releaseReservation(first),
            "First worker release failed"
        );

        checkResult(
            registry.releaseReservation(second),
            "Second worker release failed"
        );

        checkSignals(semaphore, 2);

        checkResult(
            registry.getFatalError(),
            "Cleanup caused a registry failure"
        );

        std::cout
            << "       Removed stale tokens: 2\n"
            << "       Preserved free workers: 2\n"
            << "       Preserved FIFO order: 2, 4\n";

        std::cout
            << "[PASS] Stale token cleanup and reserved semaphore protection test\n";
    }

    void testBusyWorkerCapacityProtection()
    {
        WorkerRegistry registry(3, 2);

        registerWorker(registry, 1);

        const uint64_t secondSession =
            registerWorker(registry, 2);

        WorkerReservation busy;

        checkResult(
            registry.reserveFreeWorker(
                101,
                busy),
            "Busy worker reservation failed"
        );

        check(
            busy.workerId == 1,
            "Incorrect busy worker selected"
        );

        markDead(
            registry,
            2,
            secondSession
        );

        check(
            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 0 &&

            registry.getFreeQueueSize() == 1,
            "Incorrect busy worker capacity state"
        );

        uint64_t rejectedSession = 0;

        check(
            registry.registerWorker(
                3,
                static_cast<SOCKET>(103),
                2000,
                rejectedSession
            ) == WSAENOBUFS &&

            rejectedSession == 0,
            "Stale queue capacity was not detected"
        );

        std::size_t removed = 0;

        checkResult(
            registry.purgeStaleFreeWorkers(removed),
            "Busy worker queue cleanup failed"
        );

        check(
            removed == 1 &&

            registry.getFreeQueueSize() == 0,
            "Stale worker capacity was not reclaimed"
        );

        registerWorker(registry, 3);

        const uint64_t busySession =
            busy.sessionId;

        rejectedSession = 0;

        check(
            registry.registerWorker(
                2,
                static_cast<SOCKET>(102),
                3000,
                rejectedSession
            ) == WSAENOBUFS &&

            rejectedSession == 0,
            "Registration consumed reserved busy capacity"
        );

        checkResult(
            registry.releaseReservation(busy),
            "Busy worker lost its reserved queue capacity"
        );

        check(
            registry.getActiveWorkerCount() == 2 &&

            registry.getFreeWorkerCount() == 2 &&

            registry.getFreeQueueSize() == 2,
            "Incorrect capacity after worker release"
        );

        WorkerEntry worker;

        check(
            registry.getWorker(1, worker) &&

            worker.sessionId == busySession &&

            worker.status == WorkerStatus::FREE,
            "Busy worker identity was corrupted"
        );

        checkSignals(
            registry.getFreeWorkersSemaphore(),
            2
        );

        checkResult(
            registry.getFatalError(),
            "Capacity cleanup caused a registry failure"
        );

        WorkerRegistry invalidRegistry(0);

        removed = 999;

        check(
            invalidRegistry.purgeStaleFreeWorkers(
                removed
            ) == WSAEINVAL &&

            removed == 0,
            "Invalid registry accepted queue cleanup"
        );

        std::cout
            << "[PASS] Reclaimed queue capacity and BUSY worker protection test\n";
    }

    // Owns a small Load Balancer instance for reconnect tests.
    struct ReconnectSystem
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        ConnectionHandoff handoff;

        TurReceiver tur;

        TwrReceiver twr;

        DispatcherThread td;

        ResponseThread to;

        ReconnectSystem()
            : workers(4, 2),
            tur(handoff, requests),
            twr(handoff, workers, requests),
            td(requests, workers),
            to(requests)
        {
            checkResult(
                twr.start(),
                "TWR startup failed"
            );

            checkResult(
                tur.start("127.0.0.1", 0),
                "TUR startup failed"
            );
        }

        void startProcessing()
        {
            checkResult(
                to.start(),
                "TO startup failed"
            );

            checkResult(
                td.start(),
                "TD startup failed"
            );
        }

        void checkHealth()
        {
            checkResult(
                requests.getFatalError(),
                "Request Registry internal error"
            );

            checkResult(
                workers.getFatalError(),
                "Worker Registry internal error"
            );

            checkResult(
                tur.getStatistics().lastError,
                "TUR internal error"
            );

            checkResult(
                twr.getStatistics().lastError,
                "TWR internal error"
            );

            checkResult(
                td.getStatistics().lastError,
                "TD internal error"
            );

            checkResult(
                to.getStatistics().lastError,
                "TO internal error"
            );
        }

        template<typename Predicate>
        void waitUntil(
            Predicate predicate,
            const char* message)
        {
            const uint64_t started =
                GetTickCount64();

            while (true)
            {
                checkHealth();

                if (predicate())
                {
                    return;
                }

                check(
                    GetTickCount64() - started <
                    TEST_TIMEOUT_MS,
                    message
                );

                Sleep(1);
            }
        }

        WorkerEntry getWorker(
            uint64_t workerId)
        {
            WorkerEntry worker;

            check(
                workers.getWorker(workerId, worker),
                "Worker record unavailable"
            );

            return worker;
        }

        RegisteredRequestInfo getRequest(
            uint64_t lbRequestId)
        {
            RegisteredRequestInfo request;

            check(
                requests.getRequest(
                    lbRequestId,
                    request),
                "Request record unavailable"
            );

            return request;
        }

        void stopProcessing()
        {
            checkResult(
                td.stop(),
                "TD shutdown failed"
            );

            checkResult(
                to.stop(),
                "TO shutdown failed"
            );
        }

        void stop()
        {
            stopProcessing();

            checkResult(
                tur.stop(),
                "TUR shutdown failed"
            );

            handoff.seal();

            checkResult(
                twr.stop(),
                "TWR shutdown failed"
            );

            check(
                handoff.isEmpty() &&

                workers.getActiveWorkerCount() == 0 &&

                workers.getFreeWorkerCount() == 0 &&

                twr.getStatistics().activeWorkers == 0 &&

                tur.getStatistics().activeUsers == 0,
                "System shutdown retained active resources"
            );

            checkHealth();
        }

        ReconnectSystem(
            const ReconnectSystem&
        ) = delete;

        ReconnectSystem& operator=(
            const ReconnectSystem&
            ) = delete;
    };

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
            "Message transmission failed"
        );

        check(
            bytesSent > 0,
            "Empty message transmission"
        );
    }

    uint64_t connectWorker(
        ReconnectSystem& system,
        TcpClient& worker,
        uint64_t expectedRegistrations)
    {
        checkResult(
            worker.connectTo(
                "127.0.0.1",
                system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;

        registration.workerId = WORKER_ID;

        sendChecked(worker, registration);

        system.waitUntil(
            [&]()
            {
                return
                    system.twr.getStatistics()
                    .registeredWorkers ==
                    expectedRegistrations;
            },
            "Worker registration timed out"
        );

        const WorkerEntry information =
            system.getWorker(WORKER_ID);

        check(
            information.sessionId != 0 &&

            information.status !=
            WorkerStatus::DEAD,
            "Invalid connected worker state"
        );

        return information.sessionId;
    }

    void connectUser(
        ReconnectSystem& system,
        TcpClient& user)
    {
        checkResult(
            user.connectTo(
                "127.0.0.1",
                system.tur.getPort()),
            "User connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(user, registration);

        system.waitUntil(
            [&]()
            {
                return
                    system.tur.getStatistics()
                    .activeUsers == 1;
            },
            "User registration timed out"
        );
    }

    void testRepeatedIdleWorkerReconnect()
    {
        constexpr uint64_t RECONNECT_COUNT = 12;

        ReconnectSystem system;

        uint64_t previousSession = 0;

        // No dispatcher and no requests are needed
        // to reclaim stale free worker queue capacity.
        for (uint64_t i = 1;
            i <= RECONNECT_COUNT;
            ++i)
        {
            TcpClient worker;

            const uint64_t currentSession =
                connectWorker(
                    system,
                    worker,
                    i
                );

            check(
                currentSession > previousSession,
                "Worker session was reused"
            );

            const WorkerEntry current =
                system.getWorker(WORKER_ID);

            check(
                current.status ==
                WorkerStatus::FREE &&

                system.workers.size() == 1 &&

                system.workers.getActiveWorkerCount() == 1 &&

                system.workers.getFreeWorkerCount() == 1 &&

                system.workers.getFreeQueueSize() == 1,
                "Reconnect retained stale queue tokens"
            );

            checkSignals(
                system.workers.getFreeWorkersSemaphore(),
                1
            );

            if (previousSession != 0)
            {
                WorkerFailureResult recovery;

                checkResult(
                    system.workers.recoverDisconnectedWorker(
                        system.requests,
                        WORKER_ID,
                        previousSession,
                        recovery),
                    "Old session recovery failed"
                );

                check(
                    !recovery.invalidated &&

                    !recovery.requestRequeued &&

                    !system.workers.updateHeartbeat(
                        WORKER_ID,
                        previousSession,
                        GetTickCount64()),

                    "Old worker event modified new session"
                );
            }

            HeartbeatPayload heartbeat;

            sendChecked(worker, heartbeat);

            system.waitUntil(
                [&]()
                {
                    return
                        system.twr.getStatistics()
                        .observedHeartbeats == i;
                },
                "Reconnected worker heartbeat timed out"
            );

            checkResult(
                worker.disconnect(),
                "Worker disconnection failed"
            );

            system.waitUntil(
                [&]()
                {
                    return
                        system.twr.getStatistics()
                        .disconnectedWorkers == i &&

                        system.twr.getStatistics()
                        .activeWorkers == 0;
                },
                "Worker disconnection was not observed"
            );

            const WorkerEntry dead =
                system.getWorker(WORKER_ID);

            check(
                dead.status == WorkerStatus::DEAD &&

                dead.sessionId == currentSession &&

                system.workers.getFreeWorkerCount() == 0 &&

                system.workers.getActiveWorkerCount() == 0 &&

                system.workers.getFreeQueueSize() == 1,
                "Incorrect disconnected worker state"
            );

            previousSession =
                currentSession;
        }

        const TwrStatistics statistics =
            system.twr.getStatistics();

        check(
            statistics.registeredWorkers ==
            RECONNECT_COUNT &&

            statistics.disconnectedWorkers ==
            RECONNECT_COUNT &&

            statistics.observedHeartbeats ==
            RECONNECT_COUNT &&

            statistics.rejectedWorkers == 0 &&

            statistics.recoveredRequests == 0,
            "Incorrect repeated reconnect statistics"
        );

        system.stop();

        std::size_t removed = 0;

        checkResult(
            system.workers.purgeStaleFreeWorkers(
                removed),
            "Final disconnected token cleanup failed"
        );

        check(
            removed == 1 &&

            system.workers.getFreeQueueSize() == 0,
            "Final stale queue token was retained"
        );

        checkSignals(
            system.workers.getFreeWorkersSemaphore(),
            0
        );

        std::cout
            << "       Queue capacity: 2\n"
            << "       Successful registrations: "
            << RECONNECT_COUNT << "\n"
            << "       Unique worker records: 1\n"
            << "       Observed heartbeats: "
            << statistics.observedHeartbeats << "\n";

        std::cout
            << "[PASS] Repeated TCP worker reconnect and queue capacity test\n";
    }

    // Receives ASSIGN and prepares a result in caller-owned memory.
    ResultPayload receiveAssignment(
        ReconnectSystem& system,
        TcpClient& worker,
        uint64_t expectedAttempt,
        uint8_t* output,
        std::size_t outputCapacity)
    {
        MessageReceiver receiver;

        system.waitUntil(
            [&]()
            {
                int socketError = 0;

                const ReceiveStatus status =
                    receiver.receive(
                        worker.getSocket(),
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
                    "ASSIGN reception failed"
                );

                return true;
            },
            "ASSIGN reception timed out"
        );

        MessageHeader header = {};

        const uint8_t* payload = nullptr;

        check(
            receiver.getMessage(header, payload),
            "ASSIGN message unavailable"
        );

        check(
            header.type ==
            MessageType::ASSIGN &&

            header.version ==
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::ASSIGN_FIXED_SIZE +
            sizeof(REQUEST_DATA),
            "Incorrect ASSIGN header"
        );

        AssignPayload assignment;

        check(
            PayloadCodec::deserializeAssign(
                payload,
                header.length,
                assignment),
            "ASSIGN decoding failed"
        );

        check(
            assignment.lbRequestId == 1 &&

            assignment.attemptId ==
            expectedAttempt &&

            assignment.priority ==
            Priority::MEDIUM &&

            assignment.dataSize ==
            sizeof(REQUEST_DATA) &&

            assignment.data != nullptr &&

            std::memcmp(
                assignment.data,
                REQUEST_DATA,
                sizeof(REQUEST_DATA)
            ) == 0,
            "Incorrect assignment identity or data"
        );

        ResultPayload result;

        check(
            RequestProcessor::processAssignment(
                assignment,
                output,
                outputCapacity,
                result),
            "Assignment processing failed"
        );

        check(
            receiver.consumeMessage(),
            "ASSIGN consumption failed"
        );

        return result;
    }

    void testReconnectedWorkerStaleResult()
    {
        ReconnectSystem system;

        TcpClient user;

        TcpClient oldWorker;

        TcpClient newWorker;

        connectUser(system, user);

        const uint64_t oldSession =
            connectWorker(
                system,
                oldWorker,
                1
            );

        system.startProcessing();

        RequestPayload request;

        request.clientRequestId =
            CLIENT_REQUEST_ID;

        request.priority = Priority::MEDIUM;

        request.data = REQUEST_DATA;

        request.dataSize =
            static_cast<uint32_t>(
                sizeof(REQUEST_DATA)
                );

        sendChecked(user, request);

        uint8_t oldData[
            RequestProcessor::RESULT_SIZE
        ] = {};

            const ResultPayload oldResult =
                receiveAssignment(
                    system,
                    oldWorker,
                    1,
                    oldData,
                    sizeof(oldData)
                );

            system.waitUntil(
                [&]()
                {
                    return
                        system.td.getStatistics()
                        .successfulAssignments == 1;
                },
                "Original assignment was not recorded"
            );

            const WorkerEntry originalWorker =
                system.getWorker(WORKER_ID);

            const RegisteredRequestInfo originalRequest =
                system.getRequest(1);

            check(
                originalWorker.status ==
                WorkerStatus::BUSY &&

                originalWorker.sessionId == oldSession &&

                originalWorker.currentRequestId == 1 &&

                originalRequest.status ==
                RequestStatus::IN_PROGRESS &&

                originalRequest.attemptId == 1,
                "Incorrect original worker assignment"
            );

            // Disconnect before delivering the first RESULT.
            checkResult(
                oldWorker.disconnect(),
                "Original worker disconnection failed"
            );

            system.waitUntil(
                [&]()
                {
                    return
                        system.twr.getStatistics()
                        .recoveredRequests == 1 &&

                        system.twr.getStatistics()
                        .activeWorkers == 0 &&

                        system.getRequest(1).status ==
                        RequestStatus::QUEUED;
                },
                "Original assignment recovery timed out"
            );

            // Register the same worker identifier again.
            const uint64_t newSession =
                connectWorker(
                    system,
                    newWorker,
                    2
                );

            check(
                newSession != oldSession,
                "Reconnected worker reused the previous session"
            );

            uint8_t newData[
                RequestProcessor::RESULT_SIZE
            ] = {};

                const ResultPayload newResult =
                    receiveAssignment(
                        system,
                        newWorker,
                        2,
                        newData,
                        sizeof(newData)
                    );

                system.waitUntil(
                    [&]()
                    {
                        return
                            system.td.getStatistics()
                            .successfulAssignments == 2;
                    },
                    "Recovered assignment was not recorded"
                );

                const WorkerEntry current =
                    system.getWorker(WORKER_ID);

                check(
                    current.status ==
                    WorkerStatus::BUSY &&

                    current.sessionId == newSession &&

                    current.currentRequestId == 1 &&

                    current.currentReservationId != 0 &&

                    current.currentReservationId !=
                    originalWorker.currentReservationId,
                    "Incorrect recovered worker reservation"
                );

                // Replay the previous attempt on the new TCP session.
                sendChecked(newWorker, oldResult);

                system.waitUntil(
                    [&]()
                    {
                        return
                            system.twr.getStatistics()
                            .rejectedResults == 1;
                    },
                    "Stale RESULT was not rejected"
                );

                const RegisteredRequestInfo pending =
                    system.getRequest(1);

                const WorkerEntry busy =
                    system.getWorker(WORKER_ID);

                check(
                    pending.status ==
                    RequestStatus::IN_PROGRESS &&

                    pending.attemptId == 2 &&

                    pending.assignedWorkerId == WORKER_ID &&

                    !pending.responseSent &&

                    busy.status == WorkerStatus::BUSY &&

                    busy.sessionId == newSession &&

                    busy.currentReservationId ==
                    current.currentReservationId &&

                    system.twr.getStatistics()
                    .acceptedResults == 0 &&

                    system.to.getStatistics()
                    .sentResponses == 0,
                    "Stale RESULT changed the active assignment"
                );

                WorkerHeartbeatTimeout oldTimeout;

                oldTimeout.workerId =
                    WORKER_ID;

                oldTimeout.sessionId =
                    oldSession;

                oldTimeout.lastHeartbeatMs =
                    originalWorker.lastHeartbeatMs;

                WorkerFailureResult recovery;

                checkResult(
                    system.workers.recoverExpiredWorker(
                        system.requests,
                        oldTimeout,
                        GetTickCount64() +
                        Constants::HEARTBEAT_TIMEOUT_MS,
                        Constants::HEARTBEAT_TIMEOUT_MS,
                        recovery),
                    "Old timeout event failed"
                );

                check(
                    !recovery.invalidated &&

                    !recovery.requestRequeued,
                    "Old timeout invalidated a new session"
                );

                checkResult(
                    system.workers.recoverDisconnectedWorker(
                        system.requests,
                        WORKER_ID,
                        oldSession,
                        recovery),
                    "Old disconnection event failed"
                );

                check(
                    !recovery.invalidated &&

                    !recovery.requestRequeued,
                    "Old disconnection invalidated a new session"
                );

                // Deliver the valid RESULT from attempt 2.
                sendChecked(newWorker, newResult);

                UserResponseReceiver receiver(
                    user.getSocket()
                );

                ReceivedUserResponse response;

                checkResult(
                    receiver.receive(
                        CLIENT_REQUEST_ID,
                        response,
                        TEST_TIMEOUT_MS),
                    "Recovered RESPONSE reception failed"
                );

                check(
                    response.clientRequestId ==
                    CLIENT_REQUEST_ID &&

                    response.status ==
                    ResponseStatus::SUCCESS &&

                    response.summary.sampleCount == 5 &&

                    response.summary.sum == 150 &&

                    response.summary.minimum == 10 &&

                    response.summary.maximum == 50 &&

                    response.bytesReceived == 27,
                    "Incorrect recovered RESPONSE"
                );

                system.waitUntil(
                    [&]()
                    {
                        return
                            system.twr.getStatistics()
                            .acceptedResults == 1 &&

                            system.twr.getStatistics()
                            .releasedWorkers == 1 &&

                            system.to.getStatistics()
                            .sentResponses == 1 &&

                            system.workers.getFreeWorkerCount() == 1 &&

                            system.getRequest(1).responseSent;
                    },
                    "Recovered assignment did not complete"
                );

                // Replay the successful RESULT after completion.
                sendChecked(newWorker, newResult);

                system.waitUntil(
                    [&]()
                    {
                        return
                            system.twr.getStatistics()
                            .rejectedResults == 2;
                    },
                    "Duplicate RESULT was not rejected"
                );

                system.stopProcessing();

                const RegisteredRequestInfo completed =
                    system.getRequest(1);

                check(
                    completed.status ==
                    RequestStatus::COMPLETED &&

                    completed.lbRequestId ==
                    originalRequest.lbRequestId &&

                    completed.clientRequestId ==
                    originalRequest.clientRequestId &&

                    completed.userSessionId ==
                    originalRequest.userSessionId &&

                    completed.attemptId == 2 &&

                    completed.assignedWorkerId == WORKER_ID &&

                    completed.responseSent,
                    "Recovered request identity was corrupted"
                );

                const TwrStatistics statistics =
                    system.twr.getStatistics();

                check(
                    statistics.registeredWorkers == 2 &&

                    statistics.disconnectedWorkers == 1 &&

                    statistics.activeWorkers == 1 &&

                    statistics.recoveredRequests == 1 &&

                    statistics.observedResults == 3 &&

                    statistics.acceptedResults == 1 &&

                    statistics.rejectedResults == 2 &&

                    statistics.releasedWorkers == 1,
                    "Incorrect stale result protection statistics"
                );

                check(
                    system.td.getStatistics()
                    .successfulAssignments == 2 &&

                    system.to.getStatistics()
                    .sentResponses == 1 &&

                    system.to.getStatistics()
                    .failedResponses == 0 &&

                    system.to.getStatistics()
                    .totalBytesSent == 27,
                    "Incorrect recovered response statistics"
                );

                check(
                    system.requests.size() == 1 &&

                    system.requests.getQueueSize(
                        Priority::HIGH) == 0 &&

                    system.requests.getQueueSize(
                        Priority::MEDIUM) == 0 &&

                    system.requests.getQueueSize(
                        Priority::LOW) == 0 &&

                    system.requests.getResponseQueueSize() == 0 &&

                    system.workers.getFreeQueueSize() == 1,
                    "Reconnect produced duplicate queue entries"
                );

                checkSignals(
                    system.requests.getRequestsSemaphore(),
                    0
                );

                checkSignals(
                    system.requests.getResponsesSemaphore(),
                    0
                );

                checkSignals(
                    system.workers.getFreeWorkersSemaphore(),
                    1
                );

                ReceivedUserResponse unexpected;

                check(
                    receiver.receive(
                        CLIENT_REQUEST_ID,
                        unexpected,
                        100
                    ) == WSAETIMEDOUT,
                    "Duplicate user RESPONSE received"
                );

                std::cout
                    << "       Worker ID: " << WORKER_ID << "\n"
                    << "       Old session: " << oldSession << "\n"
                    << "       New session: " << newSession << "\n"
                    << "       Original attempt: 1\n"
                    << "       Recovered attempt: 2\n"
                    << "       Observed results: 3\n"
                    << "       Accepted results: 1\n"
                    << "       Rejected results: 2\n"
                    << "       Sent responses: 1\n"
                    << "       Result sum: "
                    << response.summary.sum << "\n";

                checkResult(
                    user.disconnect(),
                    "User disconnection failed"
                );

                system.stop();

                std::cout
                    << "[PASS] Reconnected worker stale and duplicate RESULT protection test\n";
    }
}

// Runs worker reconnect and stale token cleanup tests.
void runWorkerReconnectTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testQueueSelectiveRemoval();

    testStaleTokenCleanup();

    testBusyWorkerCapacityProtection();

    testRepeatedIdleWorkerReconnect();

    testReconnectedWorkerStaleResult();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All worker reconnect tests passed.\n";
}