#include <winsock2.h>
#include <Windows.h>
#include <iostream>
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
    constexpr DWORD TEST_TIMEOUT_MS = 5000;
    constexpr DWORD WORKLOAD_TIMEOUT_MS = 15000;

    using namespace StressWorkload;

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
    void waitUntil(Predicate predicate, const char* message)
    {
        const uint64_t started = GetTickCount64();

        while (!predicate())
        {
            check(
                GetTickCount64() - started < TEST_TIMEOUT_MS,
                message
            );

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

    void buildResponse(
        uint64_t requestId,
        uint8_t(&resultData)[RequestProcessor::RESULT_SIZE],
        ResponsePayload& response
    )
    {
        uint8_t data[DATA_SIZE] = {};
        RequestPayload request;

        check(
            makeRequest(requestId, data, request),
            "Request generation failed"
        );

        AssignPayload assignment;

        assignment.lbRequestId = requestId;
        assignment.attemptId = 1;
        assignment.priority = request.priority;
        assignment.dataSize = request.dataSize;
        assignment.data = request.data;

        ResultPayload result;

        check(
            RequestProcessor::processAssignment(
                assignment, resultData, sizeof(resultData), result),
            "Request processing failed"
        );

        response.clientRequestId = requestId;
        response.status = ResponseStatus::SUCCESS;
        response.resultSize = result.resultSize;
        response.result = resultData;
    }

    void testWorkloadGeneration()
    {
        PriorityCounts counts;

        for (uint64_t id = 1; id <= MAX_REQUESTS; ++id)
        {
            uint8_t data[DATA_SIZE] = {};
            RequestPayload request;

            check(
                makeRequest(id, data, request),
                "Workload generation failed"
            );

            check(
                request.clientRequestId == id &&
                request.dataSize == DATA_SIZE &&
                request.data == data,
                "Incorrect generated request"
            );

            const ProcessingSummary expected = getExpectedSummary(id);

            uint32_t sum = 0;

            for (std::size_t i = 0; i < DATA_SIZE; ++i)
            {
                sum += data[i];
            }

            check(
                expected.sampleCount == DATA_SIZE &&
                expected.sum == sum &&
                expected.minimum == data[0] &&
                expected.maximum == data[DATA_SIZE - 1],
                "Incorrect expected result"
            );

            counts.add(request.priority);
        }

        check(
            counts.total() == 10000 &&
            counts.high == 5000 &&
            counts.medium == 3000 &&
            counts.low == 2000,
            "Incorrect workload priority distribution"
        );

        uint8_t invalidData[DATA_SIZE] = {};
        RequestPayload invalidRequest;

        check(
            !makeRequest(0, invalidData, invalidRequest) &&
            !makeRequest(MAX_REQUESTS + 1, invalidData, invalidRequest),
            "Invalid request identifier accepted"
        );

        std::cout
            << "       Generated requests: " << counts.total() << "\n"
            << "       HIGH requests: " << counts.high << "\n"
            << "       MEDIUM requests: " << counts.medium << "\n"
            << "       LOW requests: " << counts.low << "\n"
            << "[PASS] Stress workload generation test\n";
    }

    void testResponseValidation()
    {
        uint8_t firstData[RequestProcessor::RESULT_SIZE] = {};
        uint8_t secondData[RequestProcessor::RESULT_SIZE] = {};

        ResponsePayload first;
        ResponsePayload second;

        buildResponse(1, firstData, first);
        buildResponse(2, secondData, second);

        ResponseTracker tracker(2);

        check(
            tracker.isValid() &&
            !tracker.isComplete() &&
            tracker.getMissingCount() == 2,
            "Incorrect initial tracker state"
        );

        check(
            tracker.accept(second) == ValidationStatus::Accepted &&
            tracker.getMissingCount() == 1 &&
            tracker.accept(first) == ValidationStatus::Accepted &&
            tracker.isComplete(),
            "Out-of-order response validation failed"
        );

        check(
            tracker.getCounts().high == 1 &&
            tracker.getCounts().medium == 1 &&
            tracker.getCounts().low == 0,
            "Incorrect response priority counters"
        );

        ResponseTracker duplicateTracker(2);

        check(
            duplicateTracker.accept(first) == ValidationStatus::Accepted &&
            duplicateTracker.accept(first) == ValidationStatus::Duplicate &&
            duplicateTracker.getDuplicateCount() == 1 &&
            duplicateTracker.getMissingCount() == 1 &&
            !duplicateTracker.isComplete(),
            "Duplicate response was not detected"
        );

        ResponseTracker invalidTracker(2);

        ResponsePayload wrongId = first;
        wrongId.clientRequestId = 3;

        ResponsePayload wrongResult = second;
        wrongResult.clientRequestId = 1;

        ResponsePayload cancelled = first;
        cancelled.status = ResponseStatus::CANCELLED;
        cancelled.resultSize = 0;
        cancelled.result = nullptr;

        check(
            invalidTracker.accept(wrongId) == ValidationStatus::Invalid &&
            invalidTracker.accept(wrongResult) == ValidationStatus::Invalid &&
            invalidTracker.accept(cancelled) == ValidationStatus::Invalid &&
            invalidTracker.getInvalidCount() == 3 &&
            invalidTracker.getMissingCount() == 2 &&
            !invalidTracker.isComplete(),
            "Invalid response was not detected"
        );

        ResponseTracker empty(0);
        ResponseTracker oversized(MAX_REQUESTS + 1);

        check(
            !empty.isValid() && !oversized.isValid() &&
            !empty.isComplete() && !oversized.isComplete(),
            "Invalid tracker capacity accepted"
        );

        std::cout
            << "       Out-of-order responses: ACCEPTED\n"
            << "       Duplicate responses detected: 1\n"
            << "       Invalid responses detected: 3\n"
            << "[PASS] Stress response validation test\n";
    }

    struct StressSystem
    {
        ShutdownState state;
        RequestRegistry requests;
        WorkerRegistry workers;
        ConnectionHandoff handoff;

        WorkerRecoveryContext recovery;
        TurReceiver tur;
        TwrReceiver twr;
        DispatcherThread td;
        ResponseThread to;
        WorkerMonitorThread tm;
        ShutdownCoordinator coordinator;

        StressSystem()
            : recovery(workers, requests),
            tur(handoff, requests, state),
            twr(handoff, workers, requests),
            td(requests, workers),
            to(requests),
            tm(workers, WorkerRecoveryContext::handleTimeout, &recovery),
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

        StressSystem(const StressSystem&) = delete;
        StressSystem& operator=(const StressSystem&) = delete;
    };

    // Owns one TCP worker and its functional threads.
    class StressWorker
    {
    public:
        StressWorker()
        {
            InitializeCriticalSection(&sendLock_);
        }

        ~StressWorker()
        {
            delete thb_;
            delete tp_;

            client_.disconnect();

            DeleteCriticalSection(&sendLock_);
        }

        StressWorker(const StressWorker&) = delete;
        StressWorker& operator=(const StressWorker&) = delete;

        void start(uint16_t port, uint64_t workerId)
        {
            checkResult(
                client_.connectTo("127.0.0.1", port),
                "Stress worker connection failed"
            );

            RegisterWrPayload registration;
            registration.workerId = workerId;

            sendChecked(client_, registration);

            tp_ = new (std::nothrow) WorkerProcessingThread(
                client_.getSocket(), sendLock_, &sendError_
            );

            thb_ = new (std::nothrow) WorkerHeartbeatThread(
                client_.getSocket(), sendLock_, &sendError_
            );

            check(
                tp_ != nullptr && thb_ != nullptr,
                "Worker thread allocation failed"
            );

            checkResult(tp_->start(), "TP startup failed");
            checkResult(thb_->start(), "THB startup failed");
        }

        uint64_t stop()
        {
            checkResult(thb_->stop(), "THB shutdown failed");
            checkResult(tp_->stop(), "TP shutdown failed");

            const WorkerProcessingStatistics processing =
                tp_->getStatistics();

            const WorkerHeartbeatStatistics heartbeat =
                thb_->getStatistics();

            check(
                !processing.running &&
                !heartbeat.running &&
                processing.lastError == 0 &&
                heartbeat.lastError == 0 &&
                processing.shutdownError == 0 &&
                heartbeat.shutdownError == 0 &&
                processing.receivedAssignments ==
                processing.processedAssignments &&
                processing.processedAssignments ==
                processing.sentResults &&
                sendError_ == 0,
                "Incorrect final worker state"
            );

            return processing.sentResults;
        }

        void disconnect()
        {
            checkResult(client_.disconnect(), "Worker cleanup failed");
        }

    private:
        TcpClient client_;
        CRITICAL_SECTION sendLock_;
        int sendError_ = 0;

        WorkerProcessingThread* tp_ = nullptr;
        WorkerHeartbeatThread* thb_ = nullptr;
    };

    RequestDrainSnapshot getSnapshot(StressSystem& system)
    {
        RequestDrainSnapshot snapshot;

        checkResult(
            system.requests.getDrainSnapshot(snapshot),
            "Drain snapshot failed"
        );

        check(snapshot.valid, "Invalid drain snapshot");

        return snapshot;
    }

    ReceiveStatus waitForMessage(
        TcpClient& client,
        MessageReceiver& receiver,
        uint64_t started,
        DWORD timeoutMs,
        int& socketError
    )
    {
        while (true)
        {
            const uint64_t elapsed = GetTickCount64() - started;

            check(elapsed < timeoutMs, "Stress receive timed out");

            const ReceiveStatus status =
                receiver.receive(client.getSocket(), socketError);

            if (status != ReceiveStatus::WouldBlock)
            {
                return status;
            }

            fd_set readSet;

            FD_ZERO(&readSet);
            FD_SET(client.getSocket(), &readSet);

            timeval timeout = {};

            timeout.tv_sec = 0;
            timeout.tv_usec = 10000;

            const int selected = select(
                0, &readSet, nullptr, nullptr, &timeout
            );

            check(selected != SOCKET_ERROR, "Stress socket select failed");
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

    void testStressInfrastructure()
    {
        constexpr std::size_t count = SMOKE_REQUESTS;

        StressSystem system;
        TcpClient user;
        StressWorker workers[WORKER_COUNT];

        checkResult(
            user.connectTo("127.0.0.1", system.tur.getPort()),
            "Stress user connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(user, registration);

        // STEP 1: Register five workers before dispatch begins.
        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            workers[i].start(system.tur.getPort(), i + 1);

            waitUntil(
                [&]()
                {
                    checkResult(
                        system.twr.getStatistics().lastError, "TWR failure"
                    );

                    return system.workers.getFreeWorkerCount() == i + 1;
                },
                "Stress worker registration timed out"
            );
        }

        uint64_t totalRequestBytes = 0;

        const uint64_t workloadStarted = GetTickCount64();

        // STEP 2: Populate all three priority queues.
        for (uint64_t id = 1; id <= count; ++id)
        {
            uint8_t data[DATA_SIZE] = {};
            RequestPayload request;

            check(
                makeRequest(id, data, request),
                "Stress request generation failed"
            );

            totalRequestBytes += sendChecked(user, request);
        }

        waitUntil(
            [&]()
            {
                const TurStatistics statistics = system.tur.getStatistics();

                checkResult(statistics.lastError, "TUR failure");

                return statistics.observedRequests == count;
            },
            "Stress request admission timed out"
        );

        const RequestDrainSnapshot initial = getSnapshot(system);

        check(
            initial.totalRequests == count &&
            initial.queuedRequests == count &&
            initial.queuedHighRequests == 50 &&
            initial.queuedMediumRequests == 30 &&
            initial.queuedLowRequests == 20 &&
            initial.inProgressRequests == 0,
            "Incorrect initial stress queues"
        );

        // STEP 3: Start the dispatcher after creating the backlog.
        checkResult(system.td.start(), "TD startup failed");

        ResponseTracker tracker(count);
        MessageReceiver receiver;

        uint64_t totalResponseBytes = 0;

        // STEP 4: Receive responses in their actual arrival order.
        for (std::size_t i = 0; i < count; ++i)
        {
            int socketError = 0;

            const ReceiveStatus status = waitForMessage(
                user, receiver, workloadStarted,
                WORKLOAD_TIMEOUT_MS, socketError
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
                "Incorrect stress response message"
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
        }

        const uint64_t elapsedMs = GetTickCount64() - workloadStarted;

        check(
            tracker.isComplete() &&
            tracker.getCounts().high == 50 &&
            tracker.getCounts().medium == 30 &&
            tracker.getCounts().low == 20,
            "Incomplete stress response workload"
        );

        // STEP 5: Verify that all processing and delivery finished.
        waitUntil(
            [&]()
            {
                const ResponseThreadStatistics output =
                    system.to.getStatistics();

                checkResult(output.lastError, "TO failure");

                return getSnapshot(system).isDrained() &&
                    system.workers.getFreeWorkerCount() == WORKER_COUNT &&
                    output.sentResponses == count;
            },
            "Stress workload did not drain"
        );

        uint64_t processedResults = 0;

        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            processedResults += workers[i].stop();
        }

        check(
            processedResults == count,
            "Worker processing count mismatch"
        );

        // STEP 6: Shut down the complete Load Balancer.
        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report),
            "Stress system shutdown failed"
        );

        const RequestDrainSnapshot & final = report.finalSnapshot;
        const DispatcherStatistics td = system.td.getStatistics();
        const TwrStatistics twr = system.twr.getStatistics();
        const ResponseThreadStatistics to = system.to.getStatistics();
        const WorkerMonitorStatistics tm = system.tm.getStatistics();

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
            "Incorrect final stress request state"
        );

        check(
            td.successfulAssignments == count &&
            twr.registeredWorkers == WORKER_COUNT &&
            twr.observedResults == count &&
            twr.acceptedResults == count &&
            twr.rejectedResults == 0 &&
            twr.releasedWorkers == count &&
            twr.recoveredRequests == 0 &&
            tm.expiredWorkers == 0 &&
            to.sentResponses == count &&
            to.skippedResponses == 0 &&
            to.failedResponses == 0,
            "Incorrect final stress system statistics"
        );

        check(
            totalRequestBytes == count * 22 &&
            td.totalBytesSent == count * 30 &&
            totalResponseBytes == count * 27 &&
            to.totalBytesSent == totalResponseBytes,
            "Stress message byte count mismatch"
        );

        check(
            system.state.getSnapshot().phase == ShutdownPhase::STOPPED &&
            !td.running && !to.running && !tm.running &&
            system.handoff.isEmpty() &&
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeQueueSize() == 0 &&
            system.tur.getStatistics().activeUsers == 0 &&
            twr.activeWorkers == 0,
            "Stress shutdown retained active resources"
        );

        checkEmptySemaphore(system.requests.getRequestsSemaphore());
        checkEmptySemaphore(system.requests.getResponsesSemaphore());
        checkEmptySemaphore(system.workers.getFreeWorkersSemaphore());

        // STEP 7: Confirm that no extra response remains on the socket.
        int socketError = 0;

        const ReceiveStatus finalStatus = waitForMessage(
            user, receiver, GetTickCount64(), TEST_TIMEOUT_MS, socketError
        );

        check(
            finalStatus == ReceiveStatus::ConnectionClosed ||
            (finalStatus == ReceiveStatus::SocketError &&
                socketError == WSAECONNRESET),
            "Unexpected extra response after stress shutdown"
        );

        checkResult(user.disconnect(), "Stress user cleanup failed");

        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            workers[i].disconnect();
        }

        std::cout
            << "       Workers: " << WORKER_COUNT << "\n"
            << "       Submitted requests: " << count << "\n"
            << "       HIGH responses: " << tracker.getCounts().high << "\n"
            << "       MEDIUM responses: " << tracker.getCounts().medium << "\n"
            << "       LOW responses: " << tracker.getCounts().low << "\n"
            << "       Processed results: " << processedResults << "\n"
            << "       Successful assignments: " << td.successfulAssignments << "\n"
            << "       Missing responses: " << tracker.getMissingCount() << "\n"
            << "       Duplicate responses: " << tracker.getDuplicateCount() << "\n"
            << "       Invalid responses: " << tracker.getInvalidCount() << "\n"
            << "       Total REQUEST bytes: " << totalRequestBytes << "\n"
            << "       Total ASSIGN bytes: " << td.totalBytesSent << "\n"
            << "       Total RESPONSE bytes: " << totalResponseBytes << "\n"
            << "       Workload duration: " << elapsedMs << " ms\n"
            << "       Final phase: STOPPED\n"
            << "[PASS] Five-worker stress infrastructure TCP test\n";
    }
}

// Runs stress workload infrastructure tests.
void runStressInfrastructureTests()
{
    WinsockContext winsock;

    checkResult(winsock.initialize(), "Winsock initialization failed");

    testWorkloadGeneration();
    testResponseValidation();
    testStressInfrastructure();

    checkResult(winsock.cleanup(), "Winsock cleanup failed");

    std::cout << "All stress infrastructure tests passed.\n";
}