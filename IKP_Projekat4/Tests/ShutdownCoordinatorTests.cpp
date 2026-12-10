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

    // Contains all five real Load Balancer threads.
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
            tm(
                workers,
                WorkerRecoveryContext::handleTimeout,
                &recovery
            ),
            coordinator(
                state, requests, workers,
                handoff, tur, twr, td, to, tm
            )
        {
            check(state.isValid(), "Invalid shutdown state");
            check(requests.isValid(), "Invalid request registry");
            check(workers.isValid(), "Invalid worker registry");

            checkResult(twr.start(), "TWR startup failed");
            checkResult(to.start(), "TO startup failed");

            // Keep worker timeout independent of shutdown tests.
            checkResult(tm.start(100, 30000), "TM startup failed");

            checkResult(td.start(), "TD startup failed");

            checkResult(
                tur.start("127.0.0.1", 0),
                "TUR startup failed"
            );
        }

        TestSystem(const TestSystem&) = delete;
        TestSystem& operator=(const TestSystem&) = delete;
    };

    template<typename Payload>
    void sendChecked(TcpClient& client, const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                client.getSocket(), payload, bytesSent),
            "Message transmission failed"
        );

        check(bytesSent > 0, "Empty message transmission");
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
                const TurStatistics statistics =
                    system.tur.getStatistics();

                checkResult(statistics.lastError, "TUR failure");

                return statistics.activeUsers == 1;
            },
            "User registration timed out"
        );
    }

    void registerWorker(TestSystem& system, TcpClient& worker)
    {
        checkResult(
            worker.connectTo("127.0.0.1", system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;

        registration.workerId = 7;

        sendChecked(worker, registration);

        waitUntil(
            [&]()
            {
                checkResult(
                    system.twr.getStatistics().lastError,
                    "TWR failure"
                );

                return system.workers.getFreeWorkerCount() == 1;
            },
            "Worker registration timed out"
        );
    }

    void submitRequest(
        TestSystem& system,
        TcpClient& user,
        uint64_t clientId,
        Priority priority,
        uint64_t expectedCount)
    {
        RequestPayload request;

        request.clientRequestId = clientId;
        request.priority = priority;
        request.data = REQUEST_DATA;
        request.dataSize = static_cast<uint32_t>(sizeof(REQUEST_DATA));

        sendChecked(user, request);

        waitUntil(
            [&]()
            {
                const TurStatistics statistics =
                    system.tur.getStatistics();

                checkResult(statistics.lastError, "TUR failure");

                return statistics.observedRequests == expectedCount;
            },
            "Request admission timed out"
        );
    }

    // Receives a real ASSIGN and prepares its processing result.
    void receiveAssignment(
        TcpClient& worker,
        uint8_t* resultData,
        std::size_t resultCapacity,
        ResultPayload& result)
    {
        MessageReceiver receiver;

        const uint64_t started = GetTickCount64();

        while (true)
        {
            int socketError = 0;

            const ReceiveStatus status = receiver.receive(
                worker.getSocket(), socketError
            );

            if (status == ReceiveStatus::MessageReady)
            {
                break;
            }

            check(
                status == ReceiveStatus::WouldBlock,
                "ASSIGN reception failed"
            );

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
            "Incorrect assignment message"
        );

        AssignPayload assignment;

        check(
            PayloadCodec::deserializeAssign(
                payload, header.length, assignment),
            "ASSIGN decoding failed"
        );

        check(
            assignment.lbRequestId == 1 &&
            assignment.attemptId == 1 &&
            assignment.priority == Priority::HIGH,
            "Incorrect assignment metadata"
        );

        check(
            RequestProcessor::processAssignment(
                assignment, resultData, resultCapacity, result),
            "Assignment processing failed"
        );
    }

    ShutdownOptions makeOptions(uint32_t processingTimeoutMs)
    {
        ShutdownOptions options;

        options.processingTimeoutMs = processingTimeoutMs;
        options.responseTimeoutMs = TEST_TIMEOUT_MS;
        options.admissionTimeoutMs = TEST_TIMEOUT_MS;
        options.pollIntervalMs = 10;

        return options;
    }

    void checkFinalState(
        TestSystem& system,
        const ShutdownReport& report)
    {
        check(
            report.error == 0 &&
            report.admissionClosed &&
            !report.responseTimedOut &&
            report.finalSnapshot.valid &&
            report.finalSnapshot.isDrained(),
            "Graceful shutdown did not complete"
        );

        check(
            report.tdError == 0 &&
            report.tmError == 0 &&
            report.twrError == 0 &&
            report.toError == 0 &&
            report.turError == 0,
            "Functional thread shutdown failed"
        );

        check(
            system.state.getSnapshot().phase ==
            ShutdownPhase::STOPPED &&
            !system.td.getStatistics().running &&
            !system.to.getStatistics().running &&
            !system.tm.getStatistics().running &&
            system.tur.getStatistics().activeUsers == 0 &&
            system.tur.getStatistics().pendingConnections == 0 &&
            !system.tur.getStatistics().acceptingConnections &&
            system.tur.getPort() == 0 &&
            system.twr.getStatistics().activeWorkers == 0 &&
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeWorkerCount() == 0 &&
            system.handoff.isSealed() &&
            system.handoff.isEmpty(),
            "Shutdown retained active threads or connections"
        );

        check(
            getSnapshot(system).isDrained() &&
            WaitForSingleObject(
                system.requests.getRequestsSemaphore(), 0) == WAIT_TIMEOUT &&
            WaitForSingleObject(
                system.requests.getResponsesSemaphore(), 0) == WAIT_TIMEOUT,
            "Shutdown retained outstanding request signals"
        );
    }

    void checkCancelledResponse(
        UserResponseReceiver& receiver,
        uint64_t clientId)
    {
        ReceivedUserResponse response;

        checkResult(
            receiver.receive(clientId, response, TEST_TIMEOUT_MS),
            "Cancellation response reception failed"
        );

        check(
            response.clientRequestId == clientId &&
            response.status == ResponseStatus::CANCELLED &&
            response.resultSize == 0 &&
            response.bytesReceived == 17,
            "Incorrect cancellation response"
        );
    }

    void testIdleShutdown()
    {
        TestSystem system;
        ShutdownReport report;

        ShutdownOptions invalid = makeOptions(1000);
        invalid.processingTimeoutMs = 0;

        check(
            system.coordinator.shutdown(report, invalid) == WSAEINVAL &&
            system.state.isRunning() &&
            system.tur.getStatistics().acceptingConnections,
            "Invalid shutdown configuration changed system state"
        );

        checkResult(
            system.coordinator.shutdown(report, makeOptions(1000)),
            "Idle shutdown failed"
        );

        checkFinalState(system, report);

        check(
            !report.processingTimedOut &&
            report.cancellation.getTotalCancelled() == 0 &&
            report.finalSnapshot.totalRequests == 0 &&
            report.finalSnapshot.sentResponses == 0,
            "Idle shutdown created unexpected work"
        );

        std::cout << "[PASS] Idle system coordinated shutdown test\n";
    }

    void testQueuedRequestTimeout()
    {
        TestSystem system;
        TcpClient user;

        registerUser(system, user);

        submitRequest(
            system, user, 101, Priority::HIGH, 1
        );

        submitRequest(
            system, user, 102, Priority::LOW, 2
        );

        check(
            getSnapshot(system).queuedRequests == 2,
            "Incorrect initial queued request count"
        );

        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report, makeOptions(200)),
            "Queued request shutdown failed"
        );

        checkFinalState(system, report);

        check(
            report.processingTimedOut &&
            report.cancellation.cancelledQueued == 2 &&
            report.cancellation.cancelledInProgress == 0 &&
            report.finalSnapshot.cancelledRequests == 2 &&
            report.finalSnapshot.sentResponses == 2 &&
            report.finalSnapshot.undeliveredResponses == 0 &&
            system.to.getStatistics().totalBytesSent == 34,
            "Incorrect queued cancellation outcome"
        );

        UserResponseReceiver receiver(user.getSocket());

        checkCancelledResponse(receiver, 101);
        checkCancelledResponse(receiver, 102);

        checkResult(user.disconnect(), "User cleanup failed");

        std::cout
            << "       Cancelled queued requests: 2\n"
            << "       Sent cancellation responses: 2\n"
            << "       Total RESPONSE bytes: 34\n"
            << "[PASS] Queued request shutdown timeout test\n";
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

    void testSuccessfulProcessingDuringDrain()
    {
        TestSystem system;
        TcpClient user;
        TcpClient worker;

        registerWorker(system, worker);
        registerUser(system, user);

        submitRequest(
            system, user, 201, Priority::HIGH, 1
        );

        uint8_t resultData[RequestProcessor::RESULT_SIZE] = {};
        ResultPayload result;

        receiveAssignment(
            worker, resultData, sizeof(resultData), result
        );

        check(
            getSnapshot(system).inProgressRequests == 1,
            "Request was not in progress"
        );

        ShutdownContext context;

        context.coordinator = &system.coordinator;
        context.options = makeOptions(TEST_TIMEOUT_MS);

        HANDLE thread = reinterpret_cast<HANDLE>(
            _beginthreadex(
                nullptr, 0, shutdownThread, &context, 0, nullptr
            )
            );

        check(thread != nullptr, "Shutdown thread creation failed");

        waitUntil(
            [&]()
            {
                const TurStatistics statistics =
                    system.tur.getStatistics();

                checkResult(statistics.lastError, "TUR failure");

                return statistics.draining &&
                    !statistics.acceptingConnections &&
                    statistics.activeUsers == 1;
            },
            "Admission shutdown timed out"
        );

        check(
            system.state.getSnapshot().phase ==
            ShutdownPhase::DRAINING,
            "Unexpected shutdown phase"
        );

        // Complete the actual worker assignment during draining.
        sendChecked(worker, result);

        UserResponseReceiver receiver(user.getSocket());
        ReceivedUserResponse response;

        checkResult(
            receiver.receive(201, response, TEST_TIMEOUT_MS),
            "Successful response reception failed"
        );

        check(
            response.status == ResponseStatus::SUCCESS &&
            response.resultSize == 10 &&
            response.bytesReceived == 27 &&
            response.summary.sampleCount == 5 &&
            response.summary.sum == 150 &&
            response.summary.minimum == 10 &&
            response.summary.maximum == 50,
            "Incorrect successful draining response"
        );

        check(
            WaitForSingleObject(
                thread, TEST_TIMEOUT_MS * 3) == WAIT_OBJECT_0,
            "Coordinated shutdown timed out"
        );

        check(
            CloseHandle(thread) != FALSE,
            "Shutdown thread cleanup failed"
        );

        checkResult(context.error, "Coordinated shutdown failed");

        checkFinalState(system, context.report);

        check(
            !context.report.processingTimedOut &&
            context.report.cancellation.getTotalCancelled() == 0 &&
            context.report.finalSnapshot.completedRequests == 1 &&
            context.report.finalSnapshot.sentResponses == 1 &&
            system.twr.getStatistics().acceptedResults == 1 &&
            system.td.getStatistics().successfulAssignments == 1,
            "Successful processing was not preserved"
        );

        checkResult(user.disconnect(), "User cleanup failed");
        checkResult(worker.disconnect(), "Worker cleanup failed");

        std::cout
            << "       Completed requests: 1\n"
            << "       Sent SUCCESS responses: 1\n"
            << "       Result sum: 150\n"
            << "[PASS] Successful processing during coordinated drain test\n";
    }

    void testBusyWorkerShutdownTimeout()
    {
        TestSystem system;
        TcpClient user;
        TcpClient worker;

        registerWorker(system, worker);
        registerUser(system, user);

        submitRequest(
            system, user, 301, Priority::HIGH, 1
        );

        uint8_t resultData[RequestProcessor::RESULT_SIZE] = {};
        ResultPayload result;

        receiveAssignment(
            worker, resultData, sizeof(resultData), result
        );

        // Do not send RESULT.
        check(
            getSnapshot(system).inProgressRequests == 1,
            "Worker did not receive an active assignment"
        );

        submitRequest(
            system, user, 302, Priority::LOW, 2
        );

        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report, makeOptions(200)),
            "Busy worker shutdown failed"
        );

        checkFinalState(system, report);

        // TWR recovers the unfinished assignment before cancellation.
        check(
            report.processingTimedOut &&
            report.cancellation.getTotalCancelled() == 2 &&
            report.finalSnapshot.cancelledRequests == 2 &&
            report.finalSnapshot.completedRequests == 0 &&
            report.finalSnapshot.sentResponses == 2 &&
            system.twr.getStatistics().recoveredRequests == 1 &&
            system.tm.getStatistics().expiredWorkers == 0 &&
            system.twr.getStatistics().acceptedResults == 0,
            "Incorrect busy worker cancellation outcome"
        );

        UserResponseReceiver receiver(user.getSocket());

        checkCancelledResponse(receiver, 301);
        checkCancelledResponse(receiver, 302);

        check(
            system.requests.completeAssignment(7, result) == WSAEINVAL,
            "Cancelled assignment accepted a late result"
        );

        RegisteredRequestInfo information;

        check(
            system.requests.getRequest(1, information) &&
            information.status == RequestStatus::CANCELLED &&
            information.attemptId == 1 &&
            information.assignedWorkerId == 0 &&
            information.responseSent,
            "Cancelled assignment metadata was corrupted"
        );

        checkResult(user.disconnect(), "User cleanup failed");
        checkResult(worker.disconnect(), "Worker cleanup failed");

        std::cout
            << "       Recovered unfinished assignments: 1\n"
            << "       Total cancelled requests: 2\n"
            << "       Sent cancellation responses: 2\n"
            << "[PASS] Busy worker coordinated shutdown timeout test\n";
    }
}

// Runs coordinated graceful shutdown tests.
void runShutdownCoordinatorTests()
{
    WinsockContext winsock;

    checkResult(winsock.initialize(), "Winsock initialization failed");

    testIdleShutdown();
    testQueuedRequestTimeout();
    testSuccessfulProcessingDuringDrain();
    testBusyWorkerShutdownTimeout();

    checkResult(winsock.cleanup(), "Winsock cleanup failed");

    std::cout << "All shutdown coordinator tests passed.\n";
}