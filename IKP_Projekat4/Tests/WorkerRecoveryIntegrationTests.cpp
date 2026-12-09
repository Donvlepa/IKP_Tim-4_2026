#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>

#include "WinsockContext.h"
#include "TcpClient.h"
#include "ConnectionHandoff.h"
#include "TurReceiver.h"
#include "TwrReceiver.h"
#include "DispatcherThread.h"
#include "ResponseThread.h"
#include "WorkerMonitorThread.h"
#include "WorkerRecoveryHandler.h"
#include "WorkerProcessingThread.h"
#include "WorkerHeartbeatThread.h"
#include "UserResponseReceiver.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 10000;

    constexpr uint64_t FAILED_WORKER_ID = 7;

    constexpr uint64_t RECOVERY_WORKER_ID = 8;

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

    struct SharedSendState
    {
        CRITICAL_SECTION lock;

        int error = 0;

        SharedSendState()
        {
            InitializeCriticalSection(&lock);
        }

        ~SharedSendState()
        {
            DeleteCriticalSection(&lock);
        }

        SharedSendState(
            const SharedSendState&
        ) = delete;

        SharedSendState& operator=(
            const SharedSendState&
            ) = delete;
    };

    // Owns all Load Balancer functional components.
    struct RecoverySystem
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        ConnectionHandoff handoff;

        WorkerRecoveryContext recoveryContext;

        TurReceiver tur;

        TwrReceiver twr;

        DispatcherThread td;

        ResponseThread to;

        WorkerMonitorThread tm;

        RecoverySystem()
            : recoveryContext(workers, requests),
            tur(handoff, requests),
            twr(handoff, workers, requests),
            td(requests, workers),
            to(requests),
            tm(
                workers,
                WorkerRecoveryContext::handleTimeout,
                &recoveryContext
            )
        {
            checkResult(
                twr.start(),
                "TWR startup failed"
            );

            checkResult(
                tur.start("127.0.0.1", 0),
                "TUR startup failed"
            );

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

            checkResult(
                tm.getStatistics().lastError,
                "TM internal error"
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

        RegisteredRequestInfo getRequest(
            uint64_t requestId)
        {
            RegisteredRequestInfo information;

            check(
                requests.getRequest(
                    requestId,
                    information),
                "Request metadata unavailable"
            );

            return information;
        }

        WorkerEntry getWorker(
            uint64_t workerId)
        {
            WorkerEntry information;

            check(
                workers.getWorker(
                    workerId,
                    information),
                "Worker metadata unavailable"
            );

            return information;
        }

        void stopConsumers()
        {
            checkResult(
                td.stop(),
                "TD shutdown failed"
            );

            checkResult(
                tm.stop(),
                "TM shutdown failed"
            );

            checkResult(
                to.stop(),
                "TO shutdown failed"
            );
        }

        void stopReceivers()
        {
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

        RecoverySystem(
            const RecoverySystem&
        ) = delete;

        RecoverySystem& operator=(
            const RecoverySystem&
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

    void connectUser(
        RecoverySystem& system,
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

    uint64_t connectWorker(
        RecoverySystem& system,
        TcpClient& worker,
        uint64_t workerId,
        uint64_t expectedRegistrations)
    {
        checkResult(
            worker.connectTo(
                "127.0.0.1",
                system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;

        registration.workerId = workerId;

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
            system.getWorker(workerId);

        check(
            information.sessionId != 0 &&

            information.status !=
            WorkerStatus::DEAD,
            "Invalid registered worker session"
        );

        return information.sessionId;
    }

    void sendRequest(
        TcpClient& user,
        Priority priority)
    {
        RequestPayload request;

        request.clientRequestId =
            CLIENT_REQUEST_ID;

        request.priority = priority;

        request.data = REQUEST_DATA;

        request.dataSize =
            static_cast<uint32_t>(
                sizeof(REQUEST_DATA)
                );

        sendChecked(user, request);
    }

    void receiveFirstAssignment(
        RecoverySystem& system,
        TcpClient& worker,
        Priority priority)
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
                    "First ASSIGN reception failed"
                );

                return true;
            },
            "First assignment reception timed out"
        );

        MessageHeader header = {};

        const uint8_t* payload = nullptr;

        check(
            receiver.getMessage(
                header,
                payload),
            "First ASSIGN unavailable"
        );

        check(
            header.type ==
            MessageType::ASSIGN &&

            header.version ==
            Constants::PROTOCOL_VERSION,
            "Incorrect first assignment header"
        );

        AssignPayload assignment;

        check(
            PayloadCodec::deserializeAssign(
                payload,
                header.length,
                assignment),
            "First ASSIGN decoding failed"
        );

        check(
            assignment.lbRequestId == 1 &&

            assignment.attemptId == 1 &&

            assignment.priority == priority &&

            assignment.dataSize ==
            sizeof(REQUEST_DATA) &&

            assignment.data != nullptr,
            "Incorrect first assignment metadata"
        );

        for (std::size_t i = 0;
            i < sizeof(REQUEST_DATA);
            ++i)
        {
            check(
                assignment.data[i] ==
                REQUEST_DATA[i],
                "Incorrect first assignment data"
            );
        }

        check(
            receiver.consumeMessage(),
            "First ASSIGN consumption failed"
        );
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

    void testAutomaticRecovery(
        bool heartbeatTimeout)
    {
        const Priority priority =
            heartbeatTimeout
            ? Priority::LOW
            : Priority::HIGH;

        RecoverySystem system;

        TcpClient user;

        TcpClient failedWorker;

        TcpClient recoveryWorker;

        connectUser(system, user);

        const uint64_t failedSession =
            connectWorker(
                system,
                failedWorker,
                FAILED_WORKER_ID,
                1
            );

        sendRequest(user, priority);

        // The original worker receives ASSIGN but does
        // not process it or send a RESULT.
        receiveFirstAssignment(
            system,
            failedWorker,
            priority
        );

        system.waitUntil(
            [&]()
            {
                return
                    system.td.getStatistics()
                    .successfulAssignments == 1;
            },
            "First assignment was not recorded"
        );

        const RegisteredRequestInfo original =
            system.getRequest(1);

        check(
            original.status ==
            RequestStatus::IN_PROGRESS &&

            original.assignedWorkerId ==
            FAILED_WORKER_ID &&

            original.attemptId == 1 &&

            original.priority == priority &&

            original.userConnected &&

            !original.responseSent,
            "Incorrect initial request state"
        );

        const WorkerEntry busyWorker =
            system.getWorker(
                FAILED_WORKER_ID
            );

        check(
            busyWorker.status ==
            WorkerStatus::BUSY &&

            busyWorker.currentRequestId == 1 &&

            busyWorker.sessionId == failedSession,
            "Original worker is not busy"
        );

        uint64_t recoverySession = 0;

        if (heartbeatTimeout)
        {
            // Leave the TCP connection open but send
            // no heartbeat messages from the failed worker.
            checkResult(
                system.tm.start(),
                "Production monitor startup failed"
            );

            system.waitUntil(
                [&]()
                {
                    return
                        system.tm.getStatistics()
                        .expiredWorkers == 1 &&

                        system.twr.getStatistics()
                        .activeWorkers == 0 &&

                        system.getRequest(1).status ==
                        RequestStatus::QUEUED;
                },
                "Heartbeat timeout recovery failed"
            );

            const RegisteredRequestInfo queued =
                system.getRequest(1);

            check(
                queued.attemptId == 1 &&

                queued.assignedWorkerId == 0 &&

                queued.priority == priority &&

                queued.userConnected &&

                !queued.responseSent,
                "Timeout recovery changed request identity"
            );

            uint64_t head = 0;

            check(
                system.requests.peekNext(
                    priority,
                    head) &&

                head == 1 &&

                system.requests.getQueueSize(
                    priority) == 1,
                "Recovered request is not queued"
            );

            check(
                system.workers.getActiveWorkerCount() == 0,
                "Expired worker remained active"
            );

            // No worker was available during recovery.
            // Register a healthy worker afterward.
            recoverySession =
                connectWorker(
                    system,
                    recoveryWorker,
                    RECOVERY_WORKER_ID,
                    2
                );
        }
        else
        {
            // A second worker is already available
            // when the first worker disconnects.
            recoverySession =
                connectWorker(
                    system,
                    recoveryWorker,
                    RECOVERY_WORKER_ID,
                    2
                );
        }

        SharedSendState shared;

        WorkerProcessingThread tp(
            recoveryWorker.getSocket(),
            shared.lock,
            &shared.error
        );

        WorkerHeartbeatThread thb(
            recoveryWorker.getSocket(),
            shared.lock,
            &shared.error
        );

        checkResult(
            tp.start(),
            "Recovery TP startup failed"
        );

        checkResult(
            thb.start(),
            "Recovery THB startup failed"
        );

        if (!heartbeatTimeout)
        {
            // Isolate the TWR disconnection recovery path.
            checkResult(
                failedWorker.disconnect(),
                "Failed worker disconnection failed"
            );
        }

        // No manual requeue or assignment operation is used.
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

            response.resultSize ==
            RequestProcessor::RESULT_SIZE &&

            response.bytesReceived ==
            Constants::HEADER_SIZE +
            Constants::RESPONSE_FIXED_SIZE +
            RequestProcessor::RESULT_SIZE &&

            response.summary.sampleCount == 5 &&

            response.summary.sum == 150 &&

            response.summary.minimum == 10 &&

            response.summary.maximum == 50,
            "Incorrect recovered response"
        );

        system.waitUntil(
            [&]()
            {
                return
                    system.td.getStatistics()
                    .successfulAssignments == 2 &&

                    system.twr.getStatistics()
                    .acceptedResults == 1 &&

                    system.twr.getStatistics()
                    .releasedWorkers == 1 &&

                    system.twr.getStatistics()
                    .disconnectedWorkers == 1 &&

                    system.to.getStatistics()
                    .sentResponses == 1 &&

                    system.workers.getFreeWorkerCount() == 1 &&

                    tp.getStatistics().sentResults == 1 &&

                    system.getRequest(1).responseSent;
            },
            "Recovered request did not finish"
        );

        // Confirm that the healthy worker continues
        // to send valid heartbeat messages.
        system.waitUntil(
            [&]()
            {
                return
                    thb.getStatistics().sentHeartbeats >= 1 &&

                    system.twr.getStatistics()
                    .observedHeartbeats >= 1;
            },
            "Healthy worker heartbeat was not observed"
        );

        system.stopConsumers();

        const RegisteredRequestInfo completed =
            system.getRequest(1);

        check(
            completed.lbRequestId ==
            original.lbRequestId &&

            completed.clientRequestId ==
            original.clientRequestId &&

            completed.userSessionId ==
            original.userSessionId &&

            completed.priority == priority &&

            completed.status ==
            RequestStatus::COMPLETED &&

            completed.assignedWorkerId ==
            RECOVERY_WORKER_ID &&

            completed.attemptId == 2 &&

            completed.userConnected &&

            completed.responseSent,
            "Recovered request identity was corrupted"
        );

        const WorkerEntry dead =
            system.getWorker(
                FAILED_WORKER_ID
            );

        const WorkerEntry healthy =
            system.getWorker(
                RECOVERY_WORKER_ID
            );

        check(
            dead.status == WorkerStatus::DEAD &&

            dead.sessionId == failedSession &&

            dead.workerSocket == INVALID_SOCKET &&

            dead.currentRequestId == 0 &&

            dead.currentReservationId == 0,

            "Incorrect failed worker state"
        );

        check(
            healthy.status == WorkerStatus::FREE &&

            healthy.sessionId == recoverySession &&

            healthy.currentRequestId == 0 &&

            healthy.currentReservationId == 0 &&

            system.workers.getActiveWorkerCount() == 1 &&

            system.workers.getFreeWorkerCount() == 1 &&

            system.workers.getFreeQueueSize() == 1,
            "Incorrect recovered worker state"
        );

        const DispatcherStatistics dispatch =
            system.td.getStatistics();

        const TwrStatistics workerStats =
            system.twr.getStatistics();

        const ResponseThreadStatistics output =
            system.to.getStatistics();

        const WorkerMonitorStatistics monitor =
            system.tm.getStatistics();

        check(
            dispatch.successfulAssignments == 2 &&

            dispatch.totalBytesSent ==
            2 * (
                Constants::HEADER_SIZE +
                Constants::ASSIGN_FIXED_SIZE +
                sizeof(REQUEST_DATA)
                ),
            "Incorrect reassignment statistics"
        );

        check(
            workerStats.registeredWorkers == 2 &&

            workerStats.activeWorkers == 1 &&

            workerStats.disconnectedWorkers == 1 &&

            workerStats.rejectedWorkers == 0 &&

            workerStats.acceptedResults == 1 &&

            workerStats.observedResults == 1 &&

            workerStats.rejectedResults == 0 &&

            workerStats.releasedWorkers == 1 &&

            workerStats.recoveredRequests ==
            (heartbeatTimeout ? 0ULL : 1ULL),
            "Incorrect worker recovery statistics"
        );

        check(
            monitor.expiredWorkers ==
            (heartbeatTimeout ? 1ULL : 0ULL),
            "Incorrect monitor expiration count"
        );

        if (heartbeatTimeout)
        {
            check(
                monitor.lastExpiredWorkerId ==
                FAILED_WORKER_ID &&

                monitor.lastExpiredSessionId ==
                failedSession,
                "Incorrect monitor expiration identity"
            );
        }

        check(
            output.sentResponses == 1 &&

            output.failedResponses == 0 &&

            output.skippedResponses == 0 &&

            output.lastTransportError == 0 &&

            output.totalBytesSent == 27,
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

            system.requests.getResponseQueueSize() == 0,
            "Recovery duplicated queue entries"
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

        // No second RESPONSE may exist for this request.
        ReceivedUserResponse unexpected;

        check(
            receiver.receive(
                CLIENT_REQUEST_ID,
                unexpected,
                100
            ) == WSAETIMEDOUT,
            "Duplicate recovered RESPONSE received"
        );

        checkResult(
            thb.stop(),
            "Recovery THB shutdown failed"
        );

        checkResult(
            tp.stop(),
            "Recovery TP shutdown failed"
        );

        const WorkerProcessingStatistics processing =
            tp.getStatistics();

        check(
            processing.receivedAssignments == 1 &&

            processing.processedAssignments == 1 &&

            processing.sentResults == 1 &&

            processing.lastRequestId == 1 &&

            processing.lastAttemptId == 2 &&

            processing.totalBytesSent == 34 &&

            processing.lastError == 0 &&

            processing.shutdownError == 0,
            "Incorrect recovered worker processing state"
        );

        check(
            shared.error == 0,
            "Unexpected recovery worker send failure"
        );

        std::cout
            << "       Failed worker: "
            << FAILED_WORKER_ID << "\n"

            << "       Recovery worker: "
            << RECOVERY_WORKER_ID << "\n"

            << "       Original attempt: 1\n"
            << "       Recovered attempt: 2\n"

            << "       Successful assignments: "
            << dispatch.successfulAssignments << "\n"

            << "       TWR recovered requests: "
            << workerStats.recoveredRequests << "\n"

            << "       TM expired workers: "
            << monitor.expiredWorkers << "\n"

            << "       Accepted results: "
            << workerStats.acceptedResults << "\n"

            << "       Sent responses: "
            << output.sentResponses << "\n"

            << "       Result sum: "
            << response.summary.sum << "\n";

        checkResult(
            user.disconnect(),
            "User disconnection failed"
        );

        system.stopReceivers();

        if (heartbeatTimeout)
        {
            std::cout
                << "[PASS] Automatic heartbeat timeout reassignment test\n";
        }
        else
        {
            std::cout
                << "[PASS] Automatic worker disconnection reassignment test\n";
        }
    }
}

// Runs real TCP worker failure recovery integration tests.
void runWorkerRecoveryIntegrationTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testAutomaticRecovery(false);

    testAutomaticRecovery(true);

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All worker recovery integration tests passed.\n";
}