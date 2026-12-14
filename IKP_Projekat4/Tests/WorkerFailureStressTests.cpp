#include <winsock2.h>
#include <Windows.h>
#include <iostream>
#include <iomanip>
#include <cstdlib>
#include <new>

#include "StressWorkload.h"
#include "ShutdownCoordinator.h"
#include "WorkerRecoveryHandler.h"
#include "WorkerProcessingThread.h"
#include "WorkerHeartbeatThread.h"
#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    using namespace StressWorkload;

    constexpr DWORD TEST_TIMEOUT_MS = 10000;
    constexpr DWORD ADMISSION_TIMEOUT_MS = 30000;
    constexpr DWORD WORKLOAD_TIMEOUT_MS = 120000;

    constexpr uint64_t FAILED_WORKER_ID = 1;
    constexpr uint64_t RECOVERED_REQUEST_ID = 1;

    void check(bool condition, const char* message)
    {
        if (!condition)
        {
            std::cerr << "[FAIL] " << message << "\n";
            std::abort();
        }
    }

    void checkResult(int result, const char* message)
    {
        if (result != 0)
        {
            std::cerr << "[FAIL] " << message
                << " | Error: " << result << "\n";
            std::abort();
        }
    }

    template<typename Predicate>
    void waitUntil(
        Predicate predicate,
        const char* message,
        DWORD timeoutMs = TEST_TIMEOUT_MS)
    {
        const uint64_t started = GetTickCount64();

        while (!predicate())
        {
            check(GetTickCount64() - started < timeoutMs, message);
            Sleep(1);
        }
    }

    template<typename Payload>
    std::size_t sendChecked(TcpClient& client, const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(client.getSocket(), payload, bytesSent),
            "Message transmission failed"
        );

        check(bytesSent > 0, "Empty message transmission");

        return bytesSent;
    }

    // Records actual timeout decisions from the production handler.
    struct TimeoutProbe
    {
        WorkerRecoveryContext recovery;

        uint64_t workerId = 0;
        uint64_t sessionId = 0;
        uint64_t heartbeatAgeMs = 0;
        uint64_t expirationCount = 0;

        TimeoutProbe(
            WorkerRegistry& workers,
            RequestRegistry& requests)
            : recovery(workers, requests)
        {
        }

        static int handleTimeout(
            void* parameter,
            const WorkerHeartbeatTimeout& candidate,
            uint64_t nowMs,
            uint32_t timeoutMs,
            bool& expired) noexcept
        {
            TimeoutProbe* probe =
                static_cast<TimeoutProbe*>(parameter);

            if (probe == nullptr)
            {
                expired = false;
                return WSAEINVAL;
            }

            const int error = WorkerRecoveryContext::handleTimeout(
                &probe->recovery,
                candidate,
                nowMs,
                timeoutMs,
                expired
            );

            if (error == 0 && expired)
            {
                probe->workerId = candidate.workerId;
                probe->sessionId = candidate.sessionId;
                probe->heartbeatAgeMs = nowMs - candidate.lastHeartbeatMs;

                ++probe->expirationCount;
            }

            return error;
        }
    };

    // Owns the complete Load Balancer subsystem.
    struct FailureStressSystem
    {
        ShutdownState state;
        RequestRegistry requests;
        WorkerRegistry workers;
        ConnectionHandoff handoff;

        TimeoutProbe timeoutProbe;

        TurReceiver tur;
        TwrReceiver twr;
        DispatcherThread td;
        ResponseThread to;
        WorkerMonitorThread tm;
        ShutdownCoordinator coordinator;

        FailureStressSystem()
            : timeoutProbe(workers, requests),
            tur(handoff, requests, state),
            twr(handoff, workers, requests),
            td(requests, workers),
            to(requests),
            tm(workers, TimeoutProbe::handleTimeout, &timeoutProbe),
            coordinator(state, requests, workers, handoff, tur, twr, td, to, tm)
        {
            check(state.isValid(), "Invalid shutdown state");
            check(requests.isValid(), "Invalid request registry");
            check(workers.isValid(), "Invalid worker registry");

            checkResult(twr.start(), "TWR startup failed");
            checkResult(to.start(), "TO startup failed");
            checkResult(tm.start(), "TM startup failed");
            checkResult(tur.start("127.0.0.1", 0), "TUR startup failed");
        }

        void checkHealth()
        {
            checkResult(tur.getStatistics().lastError, "TUR failure");
            checkResult(twr.getStatistics().lastError, "TWR failure");
            checkResult(td.getStatistics().lastError, "TD failure");
            checkResult(to.getStatistics().lastError, "TO failure");
            checkResult(tm.getStatistics().lastError, "TM failure");
            checkResult(requests.getFatalError(), "Request registry failure");
            checkResult(workers.getFatalError(), "Worker registry failure");
        }

        RegisteredRequestInfo getRequest(uint64_t id)
        {
            RegisteredRequestInfo information;

            check(
                requests.getRequest(id, information),
                "Request metadata unavailable"
            );

            return information;
        }

        WorkerEntry getWorker(uint64_t id)
        {
            WorkerEntry information;

            check(
                workers.getWorker(id, information),
                "Worker metadata unavailable"
            );

            return information;
        }

        RequestDrainSnapshot getSnapshot()
        {
            RequestDrainSnapshot snapshot;

            checkResult(
                requests.getDrainSnapshot(snapshot),
                "Drain snapshot failed"
            );

            check(snapshot.valid, "Invalid drain snapshot");

            return snapshot;
        }
    };

    // Owns a worker connection and independently controlled threads.
    class StressWorker
    {
    public:
        StressWorker()
        {
            InitializeCriticalSection(&sendLock_);
        }

        ~StressWorker()
        {
            delete heartbeat_;
            delete processing_;

            client_.disconnect();

            DeleteCriticalSection(&sendLock_);
        }

        StressWorker(const StressWorker&) = delete;
        StressWorker& operator=(const StressWorker&) = delete;

        void connect(uint16_t port, uint64_t workerId)
        {
            checkResult(
                client_.connectTo("127.0.0.1", port),
                "Worker connection failed"
            );

            RegisterWrPayload registration;
            registration.workerId = workerId;

            sendChecked(client_, registration);

            heartbeat_ = new (std::nothrow) WorkerHeartbeatThread(
                client_.getSocket(), sendLock_, &sendError_
            );

            check(
                heartbeat_ != nullptr,
                "Heartbeat thread allocation failed"
            );

            checkResult(
                heartbeat_->start(),
                "Heartbeat thread startup failed"
            );
        }

        void startProcessing()
        {
            check(processing_ == nullptr, "Processing already started");

            processing_ = new (std::nothrow) WorkerProcessingThread(
                client_.getSocket(), sendLock_, &sendError_
            );

            check(
                processing_ != nullptr,
                "Processing thread allocation failed"
            );

            checkResult(
                processing_->start(),
                "Processing thread startup failed"
            );
        }

        void stopHeartbeat()
        {
            checkResult(
                heartbeat_->stop(),
                "Heartbeat shutdown failed"
            );

            const WorkerHeartbeatStatistics statistics =
                heartbeat_->getStatistics();

            check(
                !statistics.running &&
                statistics.lastError == 0 &&
                statistics.shutdownError == 0,
                "Incorrect heartbeat shutdown state"
            );
        }

        WorkerProcessingStatistics stop()
        {
            stopHeartbeat();

            check(
                processing_ != nullptr,
                "Missing processing thread"
            );

            checkResult(
                processing_->stop(),
                "Processing shutdown failed"
            );

            const WorkerProcessingStatistics statistics =
                processing_->getStatistics();

            check(
                !statistics.running &&
                statistics.lastError == 0 &&
                statistics.shutdownError == 0 &&
                statistics.receivedAssignments ==
                statistics.processedAssignments &&
                statistics.processedAssignments ==
                statistics.sentResults &&
                sendError_ == 0,
                "Incorrect healthy worker state"
            );

            return statistics;
        }

        TcpClient& getClient() noexcept
        {
            return client_;
        }

        void disconnect()
        {
            checkResult(
                client_.disconnect(),
                "Worker disconnection failed"
            );
        }

    private:
        TcpClient client_;

        CRITICAL_SECTION sendLock_;
        int sendError_ = 0;

        WorkerProcessingThread* processing_ = nullptr;
        WorkerHeartbeatThread* heartbeat_ = nullptr;
    };

    ReceiveStatus waitForMessage(
        TcpClient& client,
        MessageReceiver& receiver,
        uint64_t started,
        DWORD timeoutMs,
        int& socketError,
        FailureStressSystem* system = nullptr)
    {
        while (true)
        {
            check(
                GetTickCount64() - started < timeoutMs,
                "Stress message reception timed out"
            );

            const ReceiveStatus status =
                receiver.receive(client.getSocket(), socketError);

            if (status != ReceiveStatus::WouldBlock)
            {
                return status;
            }

            if (system != nullptr)
            {
                system->checkHealth();
            }

            fd_set readSet;

            FD_ZERO(&readSet);
            FD_SET(client.getSocket(), &readSet);

            timeval timeout = {};
            timeout.tv_usec = 10000;

            const int selected = select(
                0, &readSet, nullptr, nullptr, &timeout
            );

            check(
                selected != SOCKET_ERROR,
                "Stress socket select failed"
            );
        }
    }

    void checkEmptySemaphore(HANDLE semaphore)
    {
        check(
            semaphore != nullptr &&
            WaitForSingleObject(semaphore, 0) == WAIT_TIMEOUT,
            "Unexpected remaining semaphore signal"
        );
    }

    LONGLONG captureCounter()
    {
        LARGE_INTEGER counter = {};

        check(
            QueryPerformanceCounter(&counter) != FALSE,
            "Performance counter retrieval failed"
        );

        return counter.QuadPart;
    }

    void testWorkerFailureStress()
    {
        constexpr std::size_t count = MAX_REQUESTS;

        FailureStressSystem system;
        TcpClient user;
        StressWorker workers[WORKER_COUNT];

        checkResult(
            user.connectTo("127.0.0.1", system.tur.getPort()),
            "Stress user connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(user, registration);

        // STEP 1: Register all five workers.
        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            workers[i].connect(system.tur.getPort(), i + 1);

            waitUntil(
                [&]()
                {
                    system.checkHealth();

                    return system.workers.getFreeWorkerCount() == i + 1;
                },
                "Worker registration timed out"
            );
        }

        waitUntil(
            [&]()
            {
                system.checkHealth();

                return system.tur.getStatistics().activeUsers == 1;
            },
            "User registration timed out"
        );

        LARGE_INTEGER frequency = {};

        check(
            QueryPerformanceFrequency(&frequency) != FALSE &&
            frequency.QuadPart > 0,
            "Performance frequency retrieval failed"
        );

        const uint64_t workloadStarted = GetTickCount64();
        const LONGLONG startTicks = captureCounter();

        uint64_t totalRequestBytes = 0;

        // STEP 2: Submit the full workload before dispatch.
        for (uint64_t id = 1; id <= count; ++id)
        {
            check(
                GetTickCount64() - workloadStarted < WORKLOAD_TIMEOUT_MS,
                "Workload submission timed out"
            );

            uint8_t data[DATA_SIZE] = {};
            RequestPayload request;

            check(
                makeRequest(id, data, request),
                "Workload request generation failed"
            );

            totalRequestBytes += sendChecked(user, request);

            if (id % 1000 == 0)
            {
                system.checkHealth();

                std::cout
                    << "       Requests transmitted: "
                    << id << "/" << count << "\n";
            }
        }

        waitUntil(
            [&]()
            {
                system.checkHealth();

                return system.tur.getStatistics().observedRequests == count;
            },
            "Workload admission timed out",
            ADMISSION_TIMEOUT_MS
        );

        const RequestDrainSnapshot initial = system.getSnapshot();

        check(
            initial.totalRequests == count &&
            initial.queuedRequests == count &&
            initial.queuedHighRequests == 5000 &&
            initial.queuedMediumRequests == 3000 &&
            initial.queuedLowRequests == 2000,
            "Incorrect initial priority queues"
        );

        // STEP 3: Start dispatching and occupy all five workers.
        checkResult(system.td.start(), "TD startup failed");

        waitUntil(
            [&]()
            {
                system.checkHealth();

                return system.td.getStatistics().successfulAssignments ==
                    WORKER_COUNT;
            },
            "Initial worker assignments timed out"
        );

        const RequestDrainSnapshot beforeFailure = system.getSnapshot();

        check(
            beforeFailure.inProgressRequests == WORKER_COUNT &&
            beforeFailure.queuedRequests == count - WORKER_COUNT &&
            beforeFailure.completedRequests == 0 &&
            system.workers.getFreeWorkerCount() == 0 &&
            system.workers.getActiveWorkerCount() == WORKER_COUNT,
            "Incorrect initial BUSY worker state"
        );

        // STEP 4: Receive the failed worker assignment.
        MessageReceiver failedReceiver;

        int socketError = 0;

        const ReceiveStatus assignmentStatus = waitForMessage(
            workers[0].getClient(),
            failedReceiver,
            GetTickCount64(),
            TEST_TIMEOUT_MS,
            socketError,
            &system
        );

        check(
            assignmentStatus == ReceiveStatus::MessageReady,
            "Failed worker assignment reception failed"
        );

        MessageHeader assignmentHeader = {};
        const uint8_t* assignmentData = nullptr;

        check(
            failedReceiver.getMessage(assignmentHeader, assignmentData) &&
            assignmentHeader.type == MessageType::ASSIGN &&
            assignmentHeader.version == Constants::PROTOCOL_VERSION,
            "Incorrect failed worker assignment message"
        );

        AssignPayload assignment;

        check(
            PayloadCodec::deserializeAssign(
                assignmentData, assignmentHeader.length, assignment),
            "Failed worker assignment decoding failed"
        );

        check(
            assignment.lbRequestId == RECOVERED_REQUEST_ID &&
            assignment.attemptId == 1 &&
            assignment.priority == Priority::HIGH &&
            assignment.dataSize == DATA_SIZE,
            "Incorrect failed worker assignment metadata"
        );

        // Compute the result but intentionally never transmit it.
        uint8_t withheldData[RequestProcessor::RESULT_SIZE] = {};
        ResultPayload withheldResult;

        check(
            RequestProcessor::processAssignment(
                assignment, withheldData, sizeof(withheldData), withheldResult),
            "Failed worker processing simulation failed"
        );

        check(
            failedReceiver.consumeMessage(),
            "Failed worker assignment consumption failed"
        );

        const RegisteredRequestInfo original =
            system.getRequest(RECOVERED_REQUEST_ID);

        const WorkerEntry failedWorker =
            system.getWorker(FAILED_WORKER_ID);

        check(
            original.status == RequestStatus::IN_PROGRESS &&
            original.assignedWorkerId == FAILED_WORKER_ID &&
            original.attemptId == 1 &&
            original.firstAssignmentOrder == 1 &&
            failedWorker.status == WorkerStatus::BUSY &&
            failedWorker.currentRequestId == RECOVERED_REQUEST_ID,
            "Incorrect request state before failure"
        );

        waitUntil(
            [&]()
            {
                system.checkHealth();

                TwrWorkerInfo information;

                return system.twr.getWorker(FAILED_WORKER_ID, information) &&
                    information.observedHeartbeats > 0;
            },
            "Initial worker heartbeat was not observed"
        );

        // STEP 5: Simulate a silent worker failure.
        // Keep the TCP connection open without sending heartbeats.
        workers[0].stopHeartbeat();

        std::cout
            << "\n[FAILURE INJECTION]\n"
            << "Failed worker ID: " << FAILED_WORKER_ID << "\n"
            << "Affected LB request ID: " << RECOVERED_REQUEST_ID << "\n"
            << "Original assignment attempt: 1\n"
            << "Queued requests before failure: "
            << beforeFailure.queuedRequests << "\n"
            << "BUSY workers before failure: "
            << beforeFailure.inProgressRequests << "\n"
            << "Worker heartbeat transmission stopped.\n"
            << "Waiting for automatic heartbeat expiration...\n";

        // STEP 6: Wait for automatic TM recovery.
        waitUntil(
            [&]()
            {
                system.checkHealth();

                return system.tm.getStatistics().expiredWorkers >= 1;
            },
            "Worker heartbeat expiration timed out"
        );

        const WorkerMonitorStatistics expiration =
            system.tm.getStatistics();

        const WorkerEntry dead = system.getWorker(FAILED_WORKER_ID);

        check(
            expiration.expiredWorkers == 1 &&
            expiration.lastExpiredWorkerId == FAILED_WORKER_ID &&
            expiration.lastExpiredSessionId == failedWorker.sessionId &&
            dead.status == WorkerStatus::DEAD &&
            dead.sessionId == failedWorker.sessionId &&
            dead.workerSocket == INVALID_SOCKET &&
            dead.currentRequestId == 0 &&
            dead.currentReservationId == 0,
            "Incorrect expired worker state"
        );

        const RegisteredRequestInfo requeued =
            system.getRequest(RECOVERED_REQUEST_ID);

        uint64_t firstHighRequest = 0;

        check(
            requeued.status == RequestStatus::QUEUED &&
            requeued.assignedWorkerId == 0 &&
            requeued.attemptId == 1 &&
            !requeued.responseSent &&
            requeued.clientRequestId == original.clientRequestId &&
            requeued.userSessionId == original.userSessionId &&
            requeued.admittedAtTicks == original.admittedAtTicks &&
            requeued.firstAssignedAtTicks == original.firstAssignedAtTicks &&
            requeued.firstAssignmentOrder == original.firstAssignmentOrder &&
            system.requests.peekNext(Priority::HIGH, firstHighRequest) &&
            firstHighRequest == RECOVERED_REQUEST_ID,
            "Recovered request was not preserved at queue front"
        );

        const RequestDrainSnapshot afterFailure = system.getSnapshot();

        check(
            afterFailure.totalRequests == count &&
            afterFailure.inProgressRequests == WORKER_COUNT - 1 &&
            afterFailure.queuedRequests == count - WORKER_COUNT + 1 &&
            afterFailure.queuedHighRequests ==
            beforeFailure.queuedHighRequests + 1 &&
            afterFailure.queuedMediumRequests ==
            beforeFailure.queuedMediumRequests &&
            afterFailure.queuedLowRequests ==
            beforeFailure.queuedLowRequests &&
            system.workers.getActiveWorkerCount() == WORKER_COUNT - 1 &&
            system.workers.getFreeWorkerCount() == 0,
            "Incorrect recovered workload state"
        );

        for (uint64_t id = 2; id <= WORKER_COUNT; ++id)
        {
            const WorkerEntry healthy = system.getWorker(id);

            check(
                healthy.status == WorkerStatus::BUSY &&
                healthy.currentRequestId != 0 &&
                healthy.currentReservationId != 0,
                "Healthy worker assignment was lost"
            );
        }

        // Verify that TWR closes the invalidated TCP connection.
        waitUntil(
            [&]()
            {
                system.checkHealth();

                const TwrStatistics statistics = system.twr.getStatistics();

                return statistics.activeWorkers == WORKER_COUNT - 1 &&
                    statistics.disconnectedWorkers == 1;
            },
            "Expired worker connection was not closed"
        );

        const ReceiveStatus failedPeerStatus = waitForMessage(
            workers[0].getClient(),
            failedReceiver,
            GetTickCount64(),
            TEST_TIMEOUT_MS,
            socketError,
            &system
        );

        check(
            failedPeerStatus == ReceiveStatus::ConnectionClosed ||
            (failedPeerStatus == ReceiveStatus::SocketError &&
                socketError == WSAECONNRESET),
            "Unexpected message on expired worker connection"
        );

        workers[0].disconnect();

        std::cout
            << "Expired workers: " << expiration.expiredWorkers << "\n"
            << "Queued requests after recovery: "
            << afterFailure.queuedRequests << "\n"
            << "Recovered queue position: FRONT\n"
            << "Remaining healthy workers: "
            << system.workers.getActiveWorkerCount() << "\n";

        // STEP 7: Enable processing on the four healthy workers.
        const LONGLONG recoveryStarted = captureCounter();

        for (std::size_t i = 1; i < WORKER_COUNT; ++i)
        {
            workers[i].startProcessing();
        }

        ResponseTracker tracker(count);
        MessageReceiver receiver;

        uint64_t totalResponseBytes = 0;

        // STEP 8: Validate all responses regardless of arrival order.
        for (std::size_t i = 0; i < count; ++i)
        {
            const ReceiveStatus status = waitForMessage(
                user,
                receiver,
                workloadStarted,
                WORKLOAD_TIMEOUT_MS,
                socketError,
                &system
            );

            check(
                status == ReceiveStatus::MessageReady,
                "Stress response reception failed"
            );

            MessageHeader header = {};
            const uint8_t* payload = nullptr;

            check(
                receiver.getMessage(header, payload) &&
                header.type == MessageType::RESPONSE &&
                header.version == Constants::PROTOCOL_VERSION,
                "Invalid stress response message"
            );

            ResponsePayload response;

            check(
                PayloadCodec::deserializeResponse(
                    payload, header.length, response),
                "Stress response decoding failed"
            );

            check(
                tracker.accept(response) == ValidationStatus::Accepted,
                "Duplicate or invalid stress response"
            );

            totalResponseBytes += Constants::HEADER_SIZE + header.length;

            check(
                receiver.consumeMessage(),
                "Stress response consumption failed"
            );

            if ((i + 1) % 1000 == 0)
            {
                std::cout
                    << "       Responses received: "
                    << i + 1 << "/" << count << "\n";
            }
        }

        const LONGLONG workloadFinished = captureCounter();

        check(
            tracker.isComplete() &&
            tracker.getCounts().high == 5000 &&
            tracker.getCounts().medium == 3000 &&
            tracker.getCounts().low == 2000,
            "Incomplete recovered workload"
        );

        waitUntil(
            [&]()
            {
                system.checkHealth();

                return system.to.getStatistics().sentResponses == count &&
                    system.workers.getFreeWorkerCount() == WORKER_COUNT - 1 &&
                    system.getSnapshot().isDrained();
            },
            "Recovered workload did not drain"
        );

        // STEP 9: Verify every request and assignment attempt.
        std::size_t retriedRequests = 0;
        uint64_t recoveryWorkerId = 0;

        for (uint64_t id = 1; id <= count; ++id)
        {
            const RegisteredRequestInfo information = system.getRequest(id);

            check(
                information.lbRequestId == id &&
                information.clientRequestId == id &&
                information.userSessionId == original.userSessionId &&
                information.priority == getPriority(id) &&
                information.status == RequestStatus::COMPLETED &&
                information.responseSent &&
                information.firstAssignmentOrder > 0 &&
                information.firstAssignmentOrder <= count &&
                information.firstAssignedAtTicks >= information.admittedAtTicks,
                "Incorrect completed request metadata"
            );

            check(
                information.assignedWorkerId >= 2 &&
                information.assignedWorkerId <= WORKER_COUNT,
                "Request completed by expired or unknown worker"
            );

            if (id == RECOVERED_REQUEST_ID)
            {
                check(
                    information.attemptId == 2 &&
                    information.firstAssignmentOrder ==
                    original.firstAssignmentOrder &&
                    information.admittedAtTicks == original.admittedAtTicks &&
                    information.firstAssignedAtTicks ==
                    original.firstAssignedAtTicks,
                    "Recovered request timing or attempt was corrupted"
                );

                recoveryWorkerId = information.assignedWorkerId;

                ++retriedRequests;
            }
            else
            {
                check(
                    information.attemptId == 1,
                    "Unexpected additional request retry"
                );
            }
        }

        check(
            retriedRequests == 1,
            "Incorrect recovered request count"
        );

        uint64_t workerResults[WORKER_COUNT] = {};
        uint64_t totalProcessedResults = 0;
        uint64_t totalResultBytes = 0;

        for (std::size_t i = 1; i < WORKER_COUNT; ++i)
        {
            const WorkerProcessingStatistics processing = workers[i].stop();

            workerResults[i] = processing.sentResults;
            totalProcessedResults += processing.sentResults;
            totalResultBytes += processing.totalBytesSent;
        }

        check(
            totalProcessedResults == count,
            "Worker processing count mismatch"
        );

        // STEP 10: Stop and join all Load Balancer threads.
        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report),
            "Failure stress shutdown failed"
        );

        const RequestDrainSnapshot & final = report.finalSnapshot;
        const DispatcherStatistics td = system.td.getStatistics();
        const TwrStatistics twr = system.twr.getStatistics();
        const ResponseThreadStatistics to = system.to.getStatistics();
        const WorkerMonitorStatistics tm = system.tm.getStatistics();
        const TurStatistics tur = system.tur.getStatistics();

        // Read callback diagnostics after joining TM.
        const TimeoutProbe& probe = system.timeoutProbe;

        check(
            probe.expirationCount == 1 &&
            probe.workerId == FAILED_WORKER_ID &&
            probe.sessionId == failedWorker.sessionId &&
            probe.heartbeatAgeMs >= Constants::HEARTBEAT_TIMEOUT_MS,
            "Incorrect heartbeat expiration timing"
        );

        check(
            report.admissionClosed &&
            !report.processingTimedOut &&
            !report.responseTimedOut &&
            report.cancellation.getTotalCancelled() == 0 &&
            final.totalRequests == count &&
            final.completedRequests == count &&
            final.cancelledRequests == 0 &&
            final.sentResponses == count &&
            final.undeliveredResponses == 0 &&
            final.isDrained(),
            "Incorrect final recovered request state"
        );

        check(
            tur.observedRequests == count &&
            td.successfulAssignments == count + 1 &&
            twr.registeredWorkers == WORKER_COUNT &&
            twr.observedResults == count &&
            twr.acceptedResults == count &&
            twr.releasedWorkers == count &&
            twr.rejectedResults == 0 &&
            twr.recoveredRequests == 0 &&
            tm.expiredWorkers == 1 &&
            to.sentResponses == count &&
            to.skippedResponses == 0 &&
            to.failedResponses == 0,
            "Incorrect failure stress statistics"
        );

        check(
            totalRequestBytes == count * 22 &&
            td.totalBytesSent == (count + 1) * 30 &&
            totalResultBytes == count * 34 &&
            totalResponseBytes == count * 27 &&
            to.totalBytesSent == totalResponseBytes,
            "Failure stress protocol byte count mismatch"
        );

        check(
            system.state.getSnapshot().phase == ShutdownPhase::STOPPED &&
            !td.running &&
            !to.running &&
            !tm.running &&
            !tur.acceptingConnections &&
            tur.listeningPort == 0 &&
            tur.pendingConnections == 0 &&
            tur.activeUsers == 0 &&
            twr.activeWorkers == 0 &&
            system.handoff.isSealed() &&
            system.handoff.isEmpty() &&
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeWorkerCount() == 0 &&
            system.workers.getFreeQueueSize() == 0,
            "Failure stress shutdown retained resources"
        );

        checkEmptySemaphore(system.requests.getRequestsSemaphore());
        checkEmptySemaphore(system.requests.getResponsesSemaphore());
        checkEmptySemaphore(system.workers.getFreeWorkersSemaphore());

        // STEP 11: Confirm that no duplicate response remains.
        const ReceiveStatus finalStatus = waitForMessage(
            user,
            receiver,
            GetTickCount64(),
            TEST_TIMEOUT_MS,
            socketError
        );

        check(
            finalStatus == ReceiveStatus::ConnectionClosed ||
            (finalStatus == ReceiveStatus::SocketError &&
                socketError == WSAECONNRESET),
            "Unexpected extra response after shutdown"
        );

        checkResult(user.disconnect(), "User cleanup failed");

        for (std::size_t i = 1; i < WORKER_COUNT; ++i)
        {
            workers[i].disconnect();
        }

        const double totalMs =
            static_cast<double>(workloadFinished - startTicks) *
            1000.0 / static_cast<double>(frequency.QuadPart);

        const double recoveryMs =
            static_cast<double>(workloadFinished - recoveryStarted) *
            1000.0 / static_cast<double>(frequency.QuadPart);

        check(
            totalMs > 0.0 && recoveryMs > 0.0,
            "Invalid failure stress performance measurement"
        );

        const uint64_t totalProtocolBytes =
            totalRequestBytes +
            td.totalBytesSent +
            totalResultBytes +
            totalResponseBytes;

        // STEP 12: Print verified failure stress results.
        std::cout
            << "\n================================\n"
            << "      FAILURE STRESS RESULTS\n"
            << "================================\n"
            << "Initial workers: " << WORKER_COUNT << "\n"
            << "Expired workers: " << tm.expiredWorkers << "\n"
            << "Healthy workers after failure: " << WORKER_COUNT - 1 << "\n"
            << "Submitted requests: " << count << "\n"
            << "HIGH responses: " << tracker.getCounts().high << "\n"
            << "MEDIUM responses: " << tracker.getCounts().medium << "\n"
            << "LOW responses: " << tracker.getCounts().low << "\n"
            << "Successful assignments: " << td.successfulAssignments << "\n"
            << "Processed results: " << totalProcessedResults << "\n"
            << "Recovered requests: " << retriedRequests << "\n"
            << "Failed worker ID: " << FAILED_WORKER_ID << "\n"
            << "Recovery worker ID: " << recoveryWorkerId << "\n"
            << "Original attempt: 1\n"
            << "Recovered attempt: 2\n"
            << "Recovered queue position: FRONT\n"
            << "Heartbeat timeout: "
            << Constants::HEARTBEAT_TIMEOUT_MS << " ms\n"
            << "Heartbeat age at expiration: "
            << probe.heartbeatAgeMs << " ms\n"
            << "Original waiting measurements preserved: YES\n"
            << "Missing responses: " << tracker.getMissingCount() << "\n"
            << "Duplicate responses: " << tracker.getDuplicateCount() << "\n"
            << "Invalid responses: " << tracker.getInvalidCount() << "\n"
            << "Cancelled requests: " << final.cancelledRequests << "\n"
            << "\n[WORKER DISTRIBUTION]\n";

        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            std::cout
                << "Worker " << i + 1 << ": "
                << workerResults[i] << " results";

            if (i == 0)
            {
                std::cout << " (EXPIRED)";
            }

            std::cout << "\n";
        }

        std::cout
            << "\n[PROTOCOL TRAFFIC]\n"
            << "Total REQUEST bytes: " << totalRequestBytes << "\n"
            << "Total ASSIGN bytes: " << td.totalBytesSent << "\n"
            << "Total RESULT bytes: " << totalResultBytes << "\n"
            << "Total RESPONSE bytes: " << totalResponseBytes << "\n"
            << "Total workload protocol bytes: " << totalProtocolBytes << "\n";

        const std::ios::fmtflags previousFlags = std::cout.flags();
        const std::streamsize previousPrecision = std::cout.precision();

        std::cout
            << std::fixed << std::setprecision(3)
            << "\n[PERFORMANCE]\n"
            << "Total workload duration: " << totalMs << " ms\n"
            << "Post-expiration processing duration: " << recoveryMs << " ms\n"
            << "Overall throughput: "
            << static_cast<double>(count) * 1000.0 / totalMs
            << " requests/s\n";

        std::cout.flags(previousFlags);
        std::cout.precision(previousPrecision);

        std::cout
            << "\n[SHUTDOWN]\n"
            << "Remaining queued requests: " << final.queuedRequests << "\n"
            << "Remaining active requests: " << final.inProgressRequests << "\n"
            << "Remaining responses: " << final.getPendingResponseCount() << "\n"
            << "Remaining free worker tokens: "
            << system.workers.getFreeQueueSize() << "\n"
            << "Shutdown duration: " << report.elapsedMs << " ms\n"
            << "Shutdown error: " << report.error << "\n"
            << "Final phase: STOPPED\n"
            << "================================\n"
            << "[PASS] 10000-request worker heartbeat failure stress test\n";
    }
}

// Runs the full worker failure stress scenario.
void runWorkerFailureStressTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testWorkerFailureStress();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout << "All worker failure stress tests passed.\n";
}