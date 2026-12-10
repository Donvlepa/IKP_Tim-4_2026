#include <winsock2.h>
#include <Windows.h>
#include <process.h>
#include <iostream>
#include <cstdlib>

#include "ShutdownCoordinator.h"
#include "WorkerRecoveryHandler.h"
#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "RequestProcessor.h"
#include "UserResponseReceiver.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;
    constexpr uint8_t REQUEST_DATA[] = { 10, 20, 30, 40, 50 };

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

    struct TestSystem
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

        TestSystem()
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
            checkResult(tm.start(100, 60000), "TM startup failed");
            checkResult(td.start(), "TD startup failed");
            checkResult(tur.start("127.0.0.1", 0), "TUR startup failed");
        }

        TestSystem(const TestSystem&) = delete;
        TestSystem& operator=(const TestSystem&) = delete;
    };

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

    void registerWorker(
        TestSystem& system,
        TcpClient& worker,
        uint64_t workerId,
        std::size_t expectedActive)
    {
        checkResult(
            worker.connectTo("127.0.0.1", system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;
        registration.workerId = workerId;

        sendChecked(worker, registration);

        waitUntil(
            [&]()
            {
                checkResult(system.twr.getStatistics().lastError, "TWR failure");

                WorkerEntry entry;

                return system.workers.getActiveWorkerCount() == expectedActive &&
                    system.workers.getWorker(workerId, entry) &&
                    entry.status == WorkerStatus::FREE;
            },
            "Worker registration timed out"
        );
    }

    void registerUser(TestSystem& system, TcpClient& user)
    {
        checkResult(
            user.connectTo("127.0.0.1", system.tur.getPort()),
            "User connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(user, registration);

        waitUntil(
            [&]()
            {
                checkResult(system.tur.getStatistics().lastError, "TUR failure");
                return system.tur.getStatistics().activeUsers == 1;
            },
            "User registration timed out"
        );
    }

    RequestDrainSnapshot getSnapshot(TestSystem& system)
    {
        RequestDrainSnapshot snapshot;

        checkResult(
            system.requests.getDrainSnapshot(snapshot),
            "Drain snapshot failed"
        );

        check(snapshot.valid, "Invalid drain snapshot");

        return snapshot;
    }

    void receiveAssignment(
        TcpClient& worker,
        uint64_t expectedAttempt,
        uint8_t* resultData,
        std::size_t capacity,
        ResultPayload& result)
    {
        MessageReceiver receiver;

        const uint64_t started = GetTickCount64();

        while (true)
        {
            int socketError = 0;

            const ReceiveStatus status =
                receiver.receive(worker.getSocket(), socketError);

            if (status == ReceiveStatus::MessageReady)
            {
                break;
            }

            check(status == ReceiveStatus::WouldBlock, "ASSIGN reception failed");

            check(
                GetTickCount64() - started < TEST_TIMEOUT_MS,
                "ASSIGN reception timed out"
            );

            Sleep(1);
        }

        MessageHeader header = {};
        const uint8_t* payload = nullptr;

        check(
            receiver.getMessage(header, payload) &&
            header.type == MessageType::ASSIGN,
            "Invalid assignment message"
        );

        AssignPayload assignment;

        check(
            PayloadCodec::deserializeAssign(payload, header.length, assignment),
            "Assignment decoding failed"
        );

        check(
            assignment.lbRequestId == 1 &&
            assignment.attemptId == expectedAttempt &&
            assignment.priority == Priority::HIGH &&
            assignment.dataSize == sizeof(REQUEST_DATA),
            "Incorrect assignment metadata"
        );

        check(
            RequestProcessor::processAssignment(
                assignment, resultData, capacity, result),
            "Assignment processing failed"
        );
    }

    struct ShutdownContext
    {
        ShutdownCoordinator* coordinator = nullptr;
        ShutdownOptions options;
        ShutdownReport report;
        int error = 0;
    };

    unsigned __stdcall shutdownThread(void* parameter)
    {
        ShutdownContext* context =
            static_cast<ShutdownContext*>(parameter);

        context->error = context->coordinator->shutdown(
            context->report, context->options
        );

        return context->error == 0 ? 0 : 1;
    }

    void checkEmptySemaphore(HANDLE semaphore)
    {
        check(semaphore != nullptr, "Missing semaphore");

        check(
            WaitForSingleObject(semaphore, 0) == WAIT_TIMEOUT,
            "Unexpected semaphore signal"
        );
    }

    void testWorkerRecoveryDuringShutdown()
    {
        TestSystem system;

        TcpClient failedWorker;
        TcpClient recoveryWorker;
        TcpClient user;

        registerWorker(system, failedWorker, 7, 1);
        registerUser(system, user);

        const uint16_t originalPort = system.tur.getPort();

        RequestPayload request;
        request.clientRequestId = 101;
        request.priority = Priority::HIGH;
        request.data = REQUEST_DATA;
        request.dataSize = static_cast<uint32_t>(sizeof(REQUEST_DATA));

        sendChecked(user, request);

        uint8_t oldResultData[RequestProcessor::RESULT_SIZE] = {};
        ResultPayload oldResult;

        receiveAssignment(
            failedWorker, 1, oldResultData, sizeof(oldResultData), oldResult
        );

        RegisteredRequestInfo information;

        check(
            system.requests.getRequest(1, information) &&
            information.status == RequestStatus::IN_PROGRESS &&
            information.assignedWorkerId == 7 &&
            information.attemptId == 1,
            "Incorrect initial assignment state"
        );

        registerWorker(system, recoveryWorker, 8, 2);

        check(
            getSnapshot(system).inProgressRequests == 1 &&
            system.workers.getFreeWorkerCount() == 1,
            "Incorrect initial worker state"
        );

        ShutdownContext context;
        context.coordinator = &system.coordinator;
        context.options.processingTimeoutMs = 20000;
        context.options.responseTimeoutMs = TEST_TIMEOUT_MS;
        context.options.admissionTimeoutMs = TEST_TIMEOUT_MS;
        context.options.pollIntervalMs = 10;

        HANDLE thread = reinterpret_cast<HANDLE>(
            _beginthreadex(nullptr, 0, shutdownThread, &context, 0, nullptr)
            );

        check(thread != nullptr, "Shutdown thread creation failed");

        waitUntil(
            [&]()
            {
                const TurStatistics statistics = system.tur.getStatistics();

                checkResult(statistics.lastError, "TUR drain failure");

                return statistics.draining &&
                    !statistics.acceptingConnections &&
                    statistics.activeUsers == 1 &&
                    system.handoff.isSealed();
            },
            "Admission shutdown timed out"
        );

        check(
            system.state.getSnapshot().phase == ShutdownPhase::DRAINING &&
            system.tur.getPort() == 0 &&
            getSnapshot(system).inProgressRequests == 1,
            "Incorrect draining state"
        );

        // Verify that the listener rejects new connections.
        TcpClient lateUser;

        check(
            lateUser.connectTo("127.0.0.1", originalPort) != 0,
            "Draining accepted a new connection"
        );

        // Verify that an existing user cannot submit new work.
        request.clientRequestId = 102;

        const std::size_t discardedBytes = sendChecked(user, request);

        waitUntil(
            [&]()
            {
                return system.tur.getStatistics()
                    .discardedBytesDuringDrain >= discardedBytes;
            },
            "Late request was not discarded"
        );

        check(
            system.requests.size() == 1 &&
            system.tur.getStatistics().observedRequests == 1,
            "New request admitted during draining"
        );

        // Disconnect the BUSY worker without sending its RESULT.
        checkResult(failedWorker.disconnect(), "Worker disconnection failed");

        uint8_t recoveredResultData[RequestProcessor::RESULT_SIZE] = {};
        ResultPayload recoveredResult;

        receiveAssignment(
            recoveryWorker, 2,
            recoveredResultData, sizeof(recoveredResultData),
            recoveredResult
        );

        check(
            system.requests.getRequest(1, information) &&
            information.status == RequestStatus::IN_PROGRESS &&
            information.assignedWorkerId == 8 &&
            information.attemptId == 2 &&
            information.clientRequestId == 101,
            "Incorrect recovered assignment state"
        );

        // A stale RESULT must not complete the recovered request.
        sendChecked(recoveryWorker, oldResult);

        waitUntil(
            [&]()
            {
                checkResult(system.twr.getStatistics().lastError, "TWR failure");

                return system.twr.getStatistics().rejectedResults == 1;
            },
            "Stale result was not rejected"
        );

        check(
            system.requests.getRequest(1, information) &&
            information.status == RequestStatus::IN_PROGRESS &&
            information.attemptId == 2 &&
            !information.responseSent &&
            system.to.getStatistics().sentResponses == 0,
            "Stale result completed the recovered request"
        );

        // Complete the valid recovered assignment.
        sendChecked(recoveryWorker, recoveredResult);

        UserResponseReceiver receiver(user.getSocket());
        ReceivedUserResponse response;

        checkResult(
            receiver.receive(101, response, TEST_TIMEOUT_MS),
            "Recovered response reception failed"
        );

        check(
            response.status == ResponseStatus::SUCCESS &&
            response.clientRequestId == 101 &&
            response.resultSize == 10 &&
            response.bytesReceived == 27 &&
            response.summary.sampleCount == 5 &&
            response.summary.sum == 150 &&
            response.summary.minimum == 10 &&
            response.summary.maximum == 50,
            "Incorrect recovered response"
        );

        check(
            WaitForSingleObject(thread, TEST_TIMEOUT_MS * 4) == WAIT_OBJECT_0,
            "Coordinated shutdown timed out"
        );

        check(CloseHandle(thread) != FALSE, "Shutdown thread cleanup failed");
        checkResult(context.error, "Coordinated shutdown failed");

        const ShutdownReport& report = context.report;
        const RequestDrainSnapshot& snapshot = report.finalSnapshot;

        check(
            report.error == 0 &&
            report.admissionClosed &&
            !report.processingTimedOut &&
            !report.responseTimedOut &&
            report.cancellation.getTotalCancelled() == 0 &&
            snapshot.totalRequests == 1 &&
            snapshot.completedRequests == 1 &&
            snapshot.cancelledRequests == 0 &&
            snapshot.sentResponses == 1 &&
            snapshot.undeliveredResponses == 0 &&
            snapshot.isDrained(),
            "Recovered request was not drained successfully"
        );

        const DispatcherStatistics td = system.td.getStatistics();
        const TwrStatistics twr = system.twr.getStatistics();
        const ResponseThreadStatistics to = system.to.getStatistics();
        const WorkerMonitorStatistics tm = system.tm.getStatistics();

        check(
            td.successfulAssignments == 2 &&
            td.totalBytesSent == 60 &&
            twr.registeredWorkers == 2 &&
            twr.recoveredRequests == 1 &&
            twr.observedResults == 2 &&
            twr.acceptedResults == 1 &&
            twr.rejectedResults == 1 &&
            twr.releasedWorkers == 1 &&
            to.sentResponses == 1 &&
            to.skippedResponses == 0 &&
            to.failedResponses == 0 &&
            to.totalBytesSent == 27 &&
            tm.expiredWorkers == 0,
            "Incorrect recovery and shutdown statistics"
        );

        check(
            report.tdError == 0 &&
            report.tmError == 0 &&
            report.twrError == 0 &&
            report.toError == 0 &&
            report.turError == 0 &&
            system.state.getSnapshot().phase == ShutdownPhase::STOPPED &&
            !td.running &&
            !to.running &&
            !tm.running &&
            twr.activeWorkers == 0 &&
            system.tur.getStatistics().activeUsers == 0 &&
            system.tur.getStatistics().pendingConnections == 0 &&
            system.handoff.isEmpty() &&
            system.handoff.isSealed() &&
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeWorkerCount() == 0 &&
            system.workers.getFreeQueueSize() == 0,
            "Shutdown retained active resources"
        );

        checkEmptySemaphore(system.requests.getRequestsSemaphore());
        checkEmptySemaphore(system.requests.getResponsesSemaphore());
        checkEmptySemaphore(system.workers.getFreeWorkersSemaphore());

        check(
            system.requests.getRequest(1, information) &&
            information.status == RequestStatus::COMPLETED &&
            information.attemptId == 2 &&
            information.assignedWorkerId == 8 &&
            information.responseSent,
            "Final request metadata was corrupted"
        );

        // The next receive must observe connection closure,
        // not another RESPONSE.
        ReceivedUserResponse unexpected;

        check(
            receiver.receive(101, unexpected, TEST_TIMEOUT_MS) == WSAECONNRESET,
            "Unexpected response after completed shutdown"
        );

        checkResult(user.disconnect(), "User cleanup failed");
        checkResult(recoveryWorker.disconnect(), "Worker cleanup failed");

        std::cout
            << "       Original worker ID: 7\n"
            << "       Recovery worker ID: 8\n"
            << "       Original attempt: 1\n"
            << "       Recovered attempt: 2\n"
            << "       Successful assignments: 2\n"
            << "       Recovered requests: 1\n"
            << "       Rejected stale results: 1\n"
            << "       Accepted results: 1\n"
            << "       Rejected new request bytes: " << discardedBytes << "\n"
            << "       Sent responses: 1\n"
            << "       Cancelled requests: 0\n"
            << "       Result sum: 150\n"
            << "       Remaining queue items: 0\n"
            << "       Final phase: STOPPED\n"
            << "[PASS] Worker failure recovery during graceful shutdown test\n";
    }
}

// Runs final shutdown and worker recovery integration tests.
void runShutdownRecoveryIntegrationTests()
{
    WinsockContext winsock;

    checkResult(winsock.initialize(), "Winsock initialization failed");

    testWorkerRecoveryDuringShutdown();

    checkResult(winsock.cleanup(), "Winsock cleanup failed");

    std::cout << "All shutdown recovery integration tests passed.\n";
}