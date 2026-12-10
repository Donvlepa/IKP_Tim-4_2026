#include <winsock2.h>
#include <Windows.h>
#include <iostream>

#include "WinsockContext.h"
#include "ConnectionHandoff.h"
#include "TurReceiver.h"
#include "TwrReceiver.h"
#include "RequestRegistry.h"
#include "WorkerRegistry.h"
#include "DispatcherThread.h"
#include "ResponseThread.h"
#include "WorkerMonitorThread.h"
#include "WorkerRecoveryHandler.h"
#include "ShutdownState.h"
#include "ShutdownCoordinator.h"
#include "Constants.h"

namespace
{
    volatile LONG shutdownRequested = 0;

    // Signals shutdown without performing cleanup in the handler.
    BOOL WINAPI consoleControlHandler(DWORD controlType)
    {
        switch (controlType)
        {
        case CTRL_C_EVENT:
        case CTRL_BREAK_EVENT:
            InterlockedExchange(&shutdownRequested, 1);
            return TRUE;

        default:
            return FALSE;
        }
    }

    bool isShutdownRequested()
    {
        return InterlockedCompareExchange(
            &shutdownRequested, 0, 0
        ) != 0;
    }

    const char* shutdownPhaseName(ShutdownPhase phase)
    {
        switch (phase)
        {
        case ShutdownPhase::RUNNING:
            return "RUNNING";

        case ShutdownPhase::DRAINING:
            return "DRAINING";

        case ShutdownPhase::CANCELLING:
            return "CANCELLING";

        case ShutdownPhase::STOPPING:
            return "STOPPING";

        case ShutdownPhase::STOPPED:
            return "STOPPED";

        default:
            return "UNKNOWN";
        }
    }

    // Contains synchronized subsystem statistics.
    struct SystemStatistics
    {
        TurStatistics tur;
        TwrStatistics twr;
        DispatcherStatistics td;
        ResponseThreadStatistics to;
        WorkerMonitorStatistics tm;
    };

    SystemStatistics getStatistics(
        TurReceiver& tur,
        TwrReceiver& twr,
        DispatcherThread& td,
        ResponseThread& to,
        WorkerMonitorThread& tm
    )
    {
        SystemStatistics statistics;

        statistics.tur = tur.getStatistics();
        statistics.twr = twr.getStatistics();
        statistics.td = td.getStatistics();
        statistics.to = to.getStatistics();
        statistics.tm = tm.getStatistics();

        return statistics;
    }

    // Detects relevant diagnostic changes.
    bool statisticsChanged(
        const SystemStatistics& previous,
        const SystemStatistics& current
    )
    {
        return
            previous.tur.pendingConnections != current.tur.pendingConnections ||
            previous.tur.activeUsers != current.tur.activeUsers ||
            previous.tur.handedOffWorkers != current.tur.handedOffWorkers ||
            previous.tur.observedRequests != current.tur.observedRequests ||
            previous.tur.rejectedConnections != current.tur.rejectedConnections ||
            previous.tur.acceptingConnections != current.tur.acceptingConnections ||
            previous.tur.draining != current.tur.draining ||
            previous.tur.lastError != current.tur.lastError ||

            previous.twr.activeWorkers != current.twr.activeWorkers ||
            previous.twr.registeredWorkers != current.twr.registeredWorkers ||
            previous.twr.rejectedWorkers != current.twr.rejectedWorkers ||
            previous.twr.disconnectedWorkers != current.twr.disconnectedWorkers ||
            previous.twr.observedHeartbeats != current.twr.observedHeartbeats ||
            previous.twr.observedResults != current.twr.observedResults ||
            previous.twr.acceptedResults != current.twr.acceptedResults ||
            previous.twr.rejectedResults != current.twr.rejectedResults ||
            previous.twr.releasedWorkers != current.twr.releasedWorkers ||
            previous.twr.recoveredRequests != current.twr.recoveredRequests ||
            previous.twr.lastError != current.twr.lastError ||

            previous.td.running != current.td.running ||
            previous.td.successfulAssignments != current.td.successfulAssignments ||
            previous.td.retryCycles != current.td.retryCycles ||
            previous.td.lastError != current.td.lastError ||

            previous.to.running != current.to.running ||
            previous.to.sentResponses != current.to.sentResponses ||
            previous.to.skippedResponses != current.to.skippedResponses ||
            previous.to.failedResponses != current.to.failedResponses ||
            previous.to.lastError != current.to.lastError ||

            previous.tm.running != current.tm.running ||
            previous.tm.detectedCandidates != current.tm.detectedCandidates ||
            previous.tm.expiredWorkers != current.tm.expiredWorkers ||
            previous.tm.skippedCandidates != current.tm.skippedCandidates ||
            previous.tm.lastError != current.tm.lastError;
    }

    // Prints subsystem and registry diagnostics.
    void printStatistics(
        const SystemStatistics& statistics,
        RequestRegistry& requests,
        WorkerRegistry& workers,
        ShutdownState& state
    )
    {
        const TurStatistics& tur = statistics.tur;
        const TwrStatistics& twr = statistics.twr;
        const DispatcherStatistics& td = statistics.td;
        const ResponseThreadStatistics& to = statistics.to;
        const WorkerMonitorStatistics& tm = statistics.tm;

        std::cout
            << "\n================================\n"
            << "       LB SYSTEM STATISTICS\n"
            << "================================\n"

            << "System phase: "
            << shutdownPhaseName(state.getSnapshot().phase) << "\n"

            << "\n[TUR]\n"
            << "Pending connections: " << tur.pendingConnections << "\n"
            << "Active users: " << tur.activeUsers << "\n"
            << "Handed-off workers: " << tur.handedOffWorkers << "\n"
            << "Accepted requests: " << tur.observedRequests << "\n"
            << "Rejected connections: " << tur.rejectedConnections << "\n"
            << "Accepting connections: "
            << (tur.acceptingConnections ? "YES" : "NO") << "\n"
            << "Draining: " << (tur.draining ? "YES" : "NO") << "\n"
            << "Discarded incoming bytes: "
            << tur.discardedBytesDuringDrain << "\n"
            << "Last error: " << tur.lastError << "\n"

            << "\n[TWR]\n"
            << "Active worker connections: " << twr.activeWorkers << "\n"
            << "Registered worker sessions: " << twr.registeredWorkers << "\n"
            << "Disconnected workers: " << twr.disconnectedWorkers << "\n"
            << "Rejected workers: " << twr.rejectedWorkers << "\n"
            << "Observed heartbeats: " << twr.observedHeartbeats << "\n"
            << "Observed results: " << twr.observedResults << "\n"
            << "Accepted results: " << twr.acceptedResults << "\n"
            << "Rejected results: " << twr.rejectedResults << "\n"
            << "Released workers: " << twr.releasedWorkers << "\n"
            << "Recovered requests: " << twr.recoveredRequests << "\n"
            << "Last error: " << twr.lastError << "\n"

            << "\n[TD]\n"
            << "Running: " << (td.running ? "YES" : "NO") << "\n"
            << "Successful assignments: " << td.successfulAssignments << "\n"
            << "Idle cycles: " << td.idleCycles << "\n"
            << "Retry cycles: " << td.retryCycles << "\n"
            << "Request waits: " << td.requestWaits << "\n"
            << "Worker waits: " << td.workerWaits << "\n"
            << "Total ASSIGN bytes sent: " << td.totalBytesSent << "\n"
            << "HIGH counter: " << td.highCount << "\n"
            << "MEDIUM counter: " << td.mediumCount << "\n"
            << "Last error: " << td.lastError << "\n"

            << "\n[TO]\n"
            << "Running: " << (to.running ? "YES" : "NO") << "\n"
            << "Sent responses: " << to.sentResponses << "\n"
            << "Skipped disconnected responses: " << to.skippedResponses << "\n"
            << "Failed responses: " << to.failedResponses << "\n"
            << "Idle cycles: " << to.idleCycles << "\n"
            << "Total RESPONSE bytes sent: " << to.totalBytesSent << "\n"
            << "Last LB request ID: " << to.lastResult.lbRequestId << "\n"
            << "Last client request ID: " << to.lastResult.clientRequestId << "\n"
            << "Last user session ID: " << to.lastResult.userSessionId << "\n"
            << "Last transport error: " << to.lastTransportError << "\n"
            << "Last error: " << to.lastError << "\n"

            << "\n[TM]\n"
            << "Running: " << (tm.running ? "YES" : "NO") << "\n"
            << "Scan interval: "
            << WorkerMonitorThread::DEFAULT_SCAN_INTERVAL_MS << " ms\n"
            << "Heartbeat timeout: "
            << Constants::HEARTBEAT_TIMEOUT_MS << " ms\n"
            << "Scan cycles: " << tm.scanCycles << "\n"
            << "Detected candidates: " << tm.detectedCandidates << "\n"
            << "Expired workers: " << tm.expiredWorkers << "\n"
            << "Skipped candidates: " << tm.skippedCandidates << "\n"
            << "Last expired worker ID: " << tm.lastExpiredWorkerId << "\n"
            << "Last expired session ID: " << tm.lastExpiredSessionId << "\n"
            << "Last error: " << tm.lastError << "\n"

            << "\n[REQUEST REGISTRY]\n"
            << "Stored requests: " << requests.size() << "\n"
            << "QH (HIGH): " << requests.getQueueSize(Priority::HIGH) << "\n"
            << "QM (MEDIUM): " << requests.getQueueSize(Priority::MEDIUM) << "\n"
            << "QL (LOW): " << requests.getQueueSize(Priority::LOW) << "\n"
            << "Response Queue items: " << requests.getResponseQueueSize() << "\n"

            << "\n[WORKER REGISTRY]\n"
            << "Stored worker records: " << workers.size() << "\n"
            << "Active workers: " << workers.getActiveWorkerCount() << "\n"
            << "Free workers: " << workers.getFreeWorkerCount() << "\n"
            << "Free Worker Queue items: " << workers.getFreeQueueSize() << "\n"
            << "================================\n";
    }

    bool reportStartResult(const char* component, int result)
    {
        if (result != 0)
        {
            std::cerr << "[ERROR] " << component
                << " startup failed. Error: " << result << "\n";

            return false;
        }

        std::cout << "[LB] " << component
            << " thread started successfully.\n";

        return true;
    }

    void reportStopResult(
        const char* component,
        int result,
        int& exitCode
    )
    {
        if (result != 0)
        {
            std::cerr << "[ERROR] " << component
                << " shutdown failed. Error: " << result << "\n";

            exitCode = 1;
        }
        else
        {
            std::cout << "[LB] " << component << " thread stopped.\n";
        }
    }

    // Cleans up a partially initialized system.
    void stopAfterStartupFailure(
        TurReceiver& tur,
        TwrReceiver& twr,
        DispatcherThread& td,
        ResponseThread& to,
        WorkerMonitorThread& tm,
        ConnectionHandoff& handoff
    )
    {
        int exitCode = 1;

        reportStopResult("TD", td.stop(), exitCode);
        reportStopResult("TM", tm.stop(), exitCode);
        reportStopResult("TO", to.stop(), exitCode);
        reportStopResult("TUR", tur.stop(), exitCode);

        handoff.seal();

        reportStopResult("TWR", twr.stop(), exitCode);
    }

    bool checkComponent(
        const char* component,
        int error,
        bool running = true
    )
    {
        if (error == 0 && running)
        {
            return true;
        }

        std::cerr << "[ERROR] " << component
            << " internal failure. Error: " << error << "\n";

        return false;
    }

    // Checks runtime health before graceful shutdown.
    bool checkSystemHealth(
        const SystemStatistics& statistics,
        RequestRegistry& requests,
        WorkerRegistry& workers
    )
    {
        return
            checkComponent("TUR", statistics.tur.lastError) &&
            checkComponent("TWR", statistics.twr.lastError) &&

            checkComponent(
                "TD", statistics.td.lastError, statistics.td.running) &&

            checkComponent(
                "TO", statistics.to.lastError, statistics.to.running) &&

            checkComponent(
                "TM", statistics.tm.lastError, statistics.tm.running) &&

            checkComponent("Request Registry", requests.getFatalError()) &&
            checkComponent("Worker Registry", workers.getFatalError());
    }

    // Prints the final graceful shutdown report.
    void printShutdownReport(
        const ShutdownReport& report,
        ShutdownState& state
    )
    {
        const RequestDrainSnapshot& snapshot = report.finalSnapshot;

        std::cout
            << "\n================================\n"
            << "       GRACEFUL SHUTDOWN\n"
            << "================================\n"

            << "Admission closed: "
            << (report.admissionClosed ? "YES" : "NO") << "\n"

            << "Processing timeout: "
            << (report.processingTimedOut ? "YES" : "NO") << "\n"

            << "Response timeout: "
            << (report.responseTimedOut ? "YES" : "NO") << "\n"

            << "Cancelled queued requests: "
            << report.cancellation.cancelledQueued << "\n"

            << "Cancelled in-progress requests: "
            << report.cancellation.cancelledInProgress << "\n"

            << "Total cancelled requests: "
            << report.cancellation.getTotalCancelled() << "\n"

            << "Final snapshot valid: "
            << (snapshot.valid ? "YES" : "NO") << "\n";

        if (snapshot.valid)
        {
            std::cout
                << "Total requests: " << snapshot.totalRequests << "\n"
                << "Queued requests: " << snapshot.queuedRequests << "\n"
                << "In-progress requests: " << snapshot.inProgressRequests << "\n"
                << "Completed requests: " << snapshot.completedRequests << "\n"
                << "Cancelled requests: " << snapshot.cancelledRequests << "\n"
                << "Sent responses: " << snapshot.sentResponses << "\n"
                << "Undelivered responses: " << snapshot.undeliveredResponses << "\n"
                << "Queued responses: " << snapshot.queuedResponses << "\n"
                << "Active responses: " << snapshot.activeResponses << "\n"
                << "Reserved request ID: " << snapshot.reservedRequestId << "\n"
                << "Drained: " << (snapshot.isDrained() ? "YES" : "NO") << "\n";
        }

        std::cout
            << "Final phase: "
            << shutdownPhaseName(state.getSnapshot().phase) << "\n"

            << "Shutdown duration: " << report.elapsedMs << " ms\n"
            << "Shutdown error: " << report.error << "\n"
            << "================================\n";
    }

    // Runs the complete Load Balancer subsystem.
    int runServer()
    {
        // STEP 1: Initialize shared resources.
        RequestRegistry requestRegistry;

        if (!requestRegistry.isValid())
        {
            std::cerr << "[ERROR] Request Registry initialization failed."
                << " Error: " << requestRegistry.getFatalError() << "\n";

            return 1;
        }

        WorkerRegistry workerRegistry;

        if (!workerRegistry.isValid())
        {
            std::cerr << "[ERROR] Worker Registry initialization failed."
                << " Error: " << workerRegistry.getFatalError() << "\n";

            return 1;
        }

        ShutdownState shutdownState;

        if (!shutdownState.isValid())
        {
            std::cerr << "[ERROR] Shutdown state initialization failed."
                << " Error: " << shutdownState.getInitializationError() << "\n";

            return 1;
        }

        std::cout
            << "[LB] Request Registry initialized.\n"
            << "[LB] Priority queues initialized.\n"
            << "[LB] semRequests initialized.\n"
            << "[LB] Response Queue initialized.\n"
            << "[LB] semResponses initialized.\n"
            << "[LB] Worker Registry initialized.\n"
            << "[LB] Free Worker Queue initialized.\n"
            << "[LB] semFreeWorkers initialized.\n"
            << "[LB] Shutdown state initialized.\n";

        ConnectionHandoff handoff;

        WorkerRecoveryContext recoveryContext(
            workerRegistry, requestRegistry
        );

        TurReceiver tur(
            handoff, requestRegistry, shutdownState
        );

        TwrReceiver twr(
            handoff, workerRegistry, requestRegistry
        );

        DispatcherThread td(
            requestRegistry, workerRegistry
        );

        ResponseThread to(requestRegistry);

        WorkerMonitorThread tm(
            workerRegistry,
            WorkerRecoveryContext::handleTimeout,
            &recoveryContext
        );

        ShutdownCoordinator coordinator(
            shutdownState,
            requestRegistry,
            workerRegistry,
            handoff,
            tur, twr, td, to, tm
        );

        const ShutdownOptions shutdownOptions;

        // STEP 2: Start functional threads.
        // Start TUR last so admission begins only when
        // all processing and recovery components are available.
        const bool started =
            reportStartResult("TWR", twr.start()) &&
            reportStartResult("TO", to.start()) &&
            reportStartResult("TM", tm.start()) &&
            reportStartResult("TD", td.start()) &&
            reportStartResult(
                "TUR", tur.start("0.0.0.0", Constants::SERVER_PORT));

        if (!started)
        {
            stopAfterStartupFailure(tur, twr, td, to, tm, handoff);

            return 1;
        }

        std::cout
            << "[LB] Listening on port " << tur.getPort() << ".\n"
            << "[LB] Maximum TUR connections: "
            << TurReceiver::MAX_CONNECTIONS << "\n"

            << "[LB] Maximum TWR workers: "
            << TwrReceiver::MAX_WORKERS << "\n"

            << "[LB] Maximum stored requests: "
            << RequestRegistry::MAX_REQUESTS << "\n"

            << "[LB] Priority scheduling enabled.\n"
            << "[LB] RESULT processing enabled.\n"
            << "[LB] Automatic worker release enabled.\n"
            << "[LB] RESPONSE delivery enabled.\n"
            << "[LB] Heartbeat monitoring enabled.\n"
            << "[LB] Automatic request recovery enabled.\n"
            << "[LB] Automatic request reassignment enabled.\n"
            << "[LB] Graceful shutdown enabled.\n"

            << "[LB] Heartbeat timeout: "
            << Constants::HEARTBEAT_TIMEOUT_MS << " ms\n"

            << "[LB] Monitor scan interval: "
            << WorkerMonitorThread::DEFAULT_SCAN_INTERVAL_MS << " ms\n"

            << "[LB] Processing drain timeout: "
            << shutdownOptions.processingTimeoutMs << " ms\n"

            << "[LB] Response drain timeout: "
            << shutdownOptions.responseTimeoutMs << " ms\n"

            << "[LB] Server is running.\n"
            << "[LB] Press Ctrl+C to stop the server.\n";

        int exitCode = 0;

        SystemStatistics previous =
            getStatistics(tur, twr, td, to, tm);

        printStatistics(
            previous, requestRegistry, workerRegistry, shutdownState
        );

        // STEP 3: Monitor the running system.
        while (!isShutdownRequested())
        {
            const SystemStatistics current =
                getStatistics(tur, twr, td, to, tm);

            if (statisticsChanged(previous, current))
            {
                printStatistics(
                    current, requestRegistry,
                    workerRegistry, shutdownState
                );

                previous = current;
            }

            if (!checkSystemHealth(
                current, requestRegistry, workerRegistry))
            {
                exitCode = 1;

                break;
            }

            Sleep(100);
        }

        // STEP 4: Execute coordinated graceful shutdown.
        std::cout
            << "\n[LB] Shutdown requested.\n"
            << "[LB] Starting graceful shutdown...\n";

        ShutdownReport shutdownReport;

        const int shutdownError = coordinator.shutdown(
            shutdownReport, shutdownOptions
        );

        if (shutdownError != 0)
        {
            std::cerr
                << "[ERROR] Graceful shutdown failed. Error: "
                << shutdownError << "\n";

            exitCode = 1;
        }

        reportStopResult("TD", shutdownReport.tdError, exitCode);
        reportStopResult("TM", shutdownReport.tmError, exitCode);
        reportStopResult("TWR", shutdownReport.twrError, exitCode);
        reportStopResult("TO", shutdownReport.toError, exitCode);
        reportStopResult("TUR", shutdownReport.turError, exitCode);

        // STEP 5: Print final diagnostics.
        printShutdownReport(shutdownReport, shutdownState);

        printStatistics(
            getStatistics(tur, twr, td, to, tm),
            requestRegistry,
            workerRegistry,
            shutdownState
        );

        if (!handoff.isEmpty())
        {
            std::cerr << "[ERROR] Connection handoff is not empty.\n";

            exitCode = 1;
        }
        else
        {
            std::cout << "[LB] Connection handoff is empty.\n";
        }

        if (workerRegistry.getActiveWorkerCount() != 0 ||
            workerRegistry.getFreeWorkerCount() != 0)
        {
            std::cerr
                << "[ERROR] Worker Registry retained active workers.\n";

            exitCode = 1;
        }

        std::cout
            << "[LB] Remaining stored requests: "
            << requestRegistry.size() << "\n"

            << "[LB] Remaining worker records: "
            << workerRegistry.size() << "\n"

            << "[LB] Remaining queued responses: "
            << requestRegistry.getResponseQueueSize() << "\n"

            << "[LB] Registry and queue resources will be released.\n";

        return exitCode;
    }
}

int main()
{
    std::cout
        << "================================\n"
        << "          LOAD BALANCER          \n"
        << "================================\n\n";

    WinsockContext winsock;

    int result = winsock.initialize();

    if (result != 0)
    {
        std::cerr << "[ERROR] Winsock initialization failed."
            << " Error: " << result << "\n";

        return 1;
    }

    std::cout << "[LB] Winsock initialized successfully.\n";

    if (!SetConsoleCtrlHandler(consoleControlHandler, TRUE))
    {
        std::cerr << "[ERROR] Console handler registration failed."
            << " Error: " << GetLastError() << "\n";

        return 1;
    }

    int exitCode = runServer();

    result = winsock.cleanup();

    if (result != 0)
    {
        std::cerr << "[ERROR] Winsock cleanup failed."
            << " Error: " << result << "\n";

        exitCode = 1;
    }
    else
    {
        std::cout << "[LB] Winsock resources released.\n";
    }

    if (!SetConsoleCtrlHandler(consoleControlHandler, FALSE))
    {
        std::cerr << "[ERROR] Console handler cleanup failed."
            << " Error: " << GetLastError() << "\n";

        exitCode = 1;
    }

    if (exitCode == 0)
    {
        std::cout << "[LB] Server stopped successfully.\n";
    }

    return exitCode;
}