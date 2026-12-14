#include <winsock2.h>
#include <Windows.h>
#include <iostream>
#include <cstdlib>

#include "ShutdownCoordinator.h"
#include "WorkerRecoveryHandler.h"
#include "WorkerProcessingThread.h"
#include "WorkerHeartbeatThread.h"
#include "UserResponseReceiver.h"
#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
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

    // Owns the shared worker send lock.
    struct SendResources
    {
        CRITICAL_SECTION lock;
        int error = 0;

        SendResources()
        {
            InitializeCriticalSection(&lock);
        }

        ~SendResources()
        {
            DeleteCriticalSection(&lock);
        }

        SendResources(const SendResources&) = delete;
        SendResources& operator=(const SendResources&) = delete;
    };

    // Owns the complete Load Balancer test system.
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
            checkResult(tm.start(100, 60000), "TM startup failed");
            checkResult(td.start(), "TD startup failed");

            checkResult(
                tur.start("127.0.0.1", 0),
                "TUR startup failed"
            );
        }

        TestSystem(const TestSystem&) = delete;
        TestSystem& operator=(const TestSystem&) = delete;
    };

    ShutdownOptions makeOptions()
    {
        ShutdownOptions options;

        options.processingTimeoutMs = TEST_TIMEOUT_MS;
        options.responseTimeoutMs = TEST_TIMEOUT_MS;
        options.admissionTimeoutMs = TEST_TIMEOUT_MS;
        options.pollIntervalMs = 10;

        return options;
    }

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

    void registerWorker(
        TestSystem& system,
        TcpClient& worker,
        uint64_t workerId,
        std::size_t expectedCount)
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
                checkResult(
                    system.twr.getStatistics().lastError,
                    "TWR failure"
                );

                return system.workers.getActiveWorkerCount() ==
                    expectedCount &&
                    system.workers.getFreeWorkerCount() ==
                    expectedCount;
            },
            "Worker registration timed out"
        );
    }

    void checkEmptySemaphore(HANDLE semaphore)
    {
        check(semaphore != nullptr, "Missing semaphore");

        check(
            WaitForSingleObject(semaphore, 0) == WAIT_TIMEOUT,
            "Unexpected remaining semaphore signal"
        );
    }

    void checkResourceState(TestSystem& system)
    {
        const TurStatistics tur = system.tur.getStatistics();
        const TwrStatistics twr = system.twr.getStatistics();

        check(
            !system.td.getStatistics().running &&
            !system.tm.getStatistics().running &&
            !system.to.getStatistics().running,
            "Functional threads remain active"
        );

        check(
            !tur.acceptingConnections &&
            tur.listeningPort == 0 &&
            system.tur.getPort() == 0 &&
            tur.pendingConnections == 0 &&
            tur.activeUsers == 0 &&
            twr.activeWorkers == 0,
            "Active network resources remain"
        );

        check(
            system.handoff.isSealed() &&
            system.handoff.isEmpty() &&
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeWorkerCount() == 0 &&
            system.workers.getFreeQueueSize() == 0,
            "Worker resources were not finalized"
        );

        RequestDrainSnapshot snapshot;

        checkResult(
            system.requests.getDrainSnapshot(snapshot),
            "Final drain snapshot failed"
        );

        check(
            snapshot.valid &&
            snapshot.isDrained() &&
            snapshot.queuedHighRequests == 0 &&
            snapshot.queuedMediumRequests == 0 &&
            snapshot.queuedLowRequests == 0 &&
            snapshot.activeResponseId == 0 &&
            snapshot.reservedRequestId == 0 &&
            system.requests.getResponseQueueSize() == 0,
            "Outstanding request resources remain"
        );

        checkEmptySemaphore(system.requests.getRequestsSemaphore());
        checkEmptySemaphore(system.requests.getResponsesSemaphore());
        checkEmptySemaphore(system.workers.getFreeWorkersSemaphore());

        checkResult(
            system.requests.getFatalError(),
            "Request registry failure"
        );

        checkResult(
            system.workers.getFatalError(),
            "Worker registry failure"
        );
    }

    void checkPeerClosed(TcpClient& client)
    {
        waitUntil(
            [&]()
            {
                char byte = 0;

                const int received = recv(
                    client.getSocket(), &byte, 1, 0
                );

                if (received == 0)
                {
                    return true;
                }

                check(
                    received == SOCKET_ERROR,
                    "Unexpected data after shutdown"
                );

                const int error = WSAGetLastError();

                if (error == WSAEWOULDBLOCK)
                {
                    return false;
                }

                check(
                    error == WSAECONNRESET ||
                    error == WSAECONNABORTED ||
                    error == WSAENOTCONN,
                    "Unexpected connection shutdown error"
                );

                return true;
            },
            "Peer connection remained open"
        );
    }

    void disconnectClient(TcpClient& client)
    {
        checkResult(client.disconnect(), "Client cleanup failed");

        check(
            !client.isConnected() &&
            client.getSocket() == INVALID_SOCKET,
            "Client retained its TCP socket"
        );

        checkResult(
            client.disconnect(),
            "Repeated client cleanup failed"
        );
    }

    void testCompleteResourceCleanup()
    {
        TestSystem system;

        TcpClient user;
        TcpClient worker;
        TcpClient idleWorker;

        registerWorker(system, worker, 7, 1);
        registerWorker(system, idleWorker, 8, 2);
        registerUser(system, user);

        SendResources sending;

        WorkerProcessingThread tp(
            worker.getSocket(), sending.lock, &sending.error
        );

        WorkerHeartbeatThread thb(
            worker.getSocket(), sending.lock, &sending.error
        );

        checkResult(tp.start(), "TP startup failed");

        checkResult(
            thb.start(30000),
            "THB startup failed"
        );

        RequestPayload request;

        request.clientRequestId = 101;
        request.priority = Priority::HIGH;
        request.data = REQUEST_DATA;
        request.dataSize = static_cast<uint32_t>(sizeof(REQUEST_DATA));

        sendChecked(user, request);

        UserResponseReceiver receiver(user.getSocket());
        ReceivedUserResponse response;

        checkResult(
            receiver.receive(101, response, TEST_TIMEOUT_MS),
            "Response reception failed"
        );

        check(
            response.status == ResponseStatus::SUCCESS &&
            response.summary.sampleCount == 5 &&
            response.summary.sum == 150 &&
            response.summary.minimum == 10 &&
            response.summary.maximum == 50 &&
            response.bytesReceived == 27,
            "Incorrect processing result"
        );

        waitUntil(
            [&]()
            {
                return system.workers.getFreeWorkerCount() == 2 &&
                    system.workers.getFreeQueueSize() == 2 &&
                    system.to.getStatistics().sentResponses == 1;
            },
            "Workers were not released"
        );

        const std::size_t tokensBefore =
            system.workers.getFreeQueueSize();

        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report, makeOptions()),
            "Complete resource shutdown failed"
        );

        check(
            report.error == 0 &&
            report.admissionClosed &&
            !report.processingTimedOut &&
            !report.responseTimedOut &&
            report.finalSnapshot.completedRequests == 1 &&
            report.finalSnapshot.sentResponses == 1 &&
            report.cancellation.getTotalCancelled() == 0 &&
            system.state.getSnapshot().phase == ShutdownPhase::STOPPED,
            "Incorrect successful shutdown report"
        );

        checkResourceState(system);

        // TP must detect the server-side socket closure.
        waitUntil(
            [&]()
            {
                return !tp.getStatistics().running;
            },
            "TP did not stop after server shutdown"
        );

        check(
            tp.getStatistics().peerClosed &&
            tp.getStatistics().lastError == 0,
            "TP did not observe orderly peer closure"
        );

        checkResult(thb.stop(), "THB cleanup failed");
        checkResult(tp.stop(), "TP cleanup failed");

        check(
            !tp.getStatistics().running &&
            !thb.getStatistics().running &&
            tp.getStatistics().sentResults == 1 &&
            sending.error == 0,
            "Worker retained active resources"
        );

        checkPeerClosed(user);
        checkPeerClosed(idleWorker);

        disconnectClient(user);
        disconnectClient(worker);
        disconnectClient(idleWorker);

        checkResult(tp.stop(), "Repeated TP cleanup failed");
        checkResult(thb.stop(), "Repeated THB cleanup failed");

        std::cout
            << "       Free worker tokens before shutdown: "
            << tokensBefore << "\n"
            << "       Free worker tokens after shutdown: "
            << system.workers.getFreeQueueSize() << "\n"
            << "       Active Load Balancer threads: 0\n"
            << "       Active Worker threads: 0\n"
            << "       Remaining semaphore signals: 0\n"
            << "[PASS] Complete system resource cleanup test\n";
    }

    // Executes one complete startup and shutdown lifecycle.
    void runIdleCycle()
    {
        TestSystem system;

        TcpClient worker;
        TcpClient user;
        TcpClient pending;

        registerWorker(system, worker, 7, 1);
        registerUser(system, user);

        checkResult(
            pending.connectTo("127.0.0.1", system.tur.getPort()),
            "Pending connection failed"
        );

        waitUntil(
            [&]()
            {
                return system.tur.getStatistics().pendingConnections == 1;
            },
            "Pending connection was not accepted"
        );

        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report, makeOptions()),
            "Repeated lifecycle shutdown failed"
        );

        check(
            report.error == 0 &&
            report.admissionClosed &&
            report.finalSnapshot.totalRequests == 0 &&
            system.state.getSnapshot().phase == ShutdownPhase::STOPPED,
            "Incorrect idle lifecycle shutdown state"
        );

        checkResourceState(system);

        checkPeerClosed(worker);
        checkPeerClosed(user);
        checkPeerClosed(pending);

        disconnectClient(worker);
        disconnectClient(user);
        disconnectClient(pending);

        checkResult(system.td.stop(), "Repeated TD cleanup failed");
        checkResult(system.tm.stop(), "Repeated TM cleanup failed");
        checkResult(system.twr.stop(), "Repeated TWR cleanup failed");
        checkResult(system.to.stop(), "Repeated TO cleanup failed");
        checkResult(system.tur.stop(), "Repeated TUR cleanup failed");

        checkResourceState(system);
    }

    void testRepeatedResourceCleanup()
    {
        constexpr int CYCLE_COUNT = 5;

        // Warm up Winsock and runtime thread resources.
        runIdleCycle();

        DWORD handlesBefore = 0;
        DWORD handlesAfter = 0;

        check(
            GetProcessHandleCount(
                GetCurrentProcess(), &handlesBefore) != FALSE,
            "Initial process handle count failed"
        );

        for (int i = 0; i < CYCLE_COUNT; ++i)
        {
            runIdleCycle();
        }

        check(
            GetProcessHandleCount(
                GetCurrentProcess(), &handlesAfter) != FALSE,
            "Final process handle count failed"
        );

        // Process-wide handle counts are diagnostic only.
        // Each lifecycle verifies its owned resources separately.
        std::cout
            << "       Successful startup/shutdown cycles: "
            << CYCLE_COUNT << "\n"
            << "       Process handles before: "
            << handlesBefore << "\n"
            << "       Process handles after: "
            << handlesAfter << "\n"
            << "       Active system resources after each cycle: 0\n"
            << "[PASS] Repeated system lifecycle cleanup test\n";
    }

    void testCleanupAfterOutputFailure()
    {
        TestSystem system;

        TcpClient user;
        TcpClient worker;

        registerWorker(system, worker, 7, 1);
        registerUser(system, user);

        // Simulate an unexpectedly terminated output component.
        checkResult(
            system.to.stop(),
            "Output failure simulation failed"
        );

        ShutdownReport report;

        const int error = system.coordinator.shutdown(
            report, makeOptions()
        );

        check(
            error == ERROR_INVALID_DATA &&
            report.error == error &&
            report.tdError == 0 &&
            report.tmError == 0 &&
            report.twrError == 0 &&
            report.toError == 0 &&
            report.turError == 0,
            "Output failure was not reported correctly"
        );

        check(
            system.state.getSnapshot().phase == ShutdownPhase::STOPPING,
            "Failed shutdown was incorrectly marked successful"
        );

        checkResourceState(system);

        checkPeerClosed(user);
        checkPeerClosed(worker);

        disconnectClient(user);
        disconnectClient(worker);

        std::cout
            << "       Shutdown failure preserved: YES\n"
            << "       Remaining worker tokens: 0\n"
            << "       Remaining semaphore signals: 0\n"
            << "       Remaining active connections: 0\n"
            << "[PASS] Resource cleanup after component failure test\n";
    }
}

// Runs final resource cleanup tests.
void runShutdownResourceTests()
{
    WinsockContext winsock;

    checkResult(winsock.initialize(), "Winsock initialization failed");

    testCompleteResourceCleanup();
    testRepeatedResourceCleanup();
    testCleanupAfterOutputFailure();

    checkResult(winsock.cleanup(), "Winsock cleanup failed");

    std::cout << "All shutdown resource tests passed.\n";
}