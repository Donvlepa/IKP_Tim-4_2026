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
#include "Constants.h"

namespace
{
    volatile LONG shutdownRequested = 0;

    // Handles console shutdown signals.
    BOOL WINAPI consoleControlHandler(
        DWORD controlType
    )
    {
        switch (controlType)
        {
        case CTRL_C_EVENT:
        case CTRL_BREAK_EVENT:

            InterlockedExchange(
                &shutdownRequested,
                1
            );

            return TRUE;

        default:

            return FALSE;
        }
    }

    bool isShutdownRequested()
    {
        return InterlockedCompareExchange(
            &shutdownRequested,
            0,
            0
        ) != 0;
    }

    // Contains a diagnostic snapshot of system threads.
    struct SystemStatistics
    {
        TurStatistics tur;

        TwrStatistics twr;

        DispatcherStatistics td;

        ResponseThreadStatistics to;

        WorkerMonitorStatistics tm;
    };

    // Retrieves synchronized thread statistics.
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
            previous.tur.pendingConnections !=
            current.tur.pendingConnections ||

            previous.tur.activeUsers !=
            current.tur.activeUsers ||

            previous.tur.handedOffWorkers !=
            current.tur.handedOffWorkers ||

            previous.tur.observedRequests !=
            current.tur.observedRequests ||

            previous.tur.rejectedConnections !=
            current.tur.rejectedConnections ||

            previous.tur.lastError !=
            current.tur.lastError ||

            previous.twr.activeWorkers !=
            current.twr.activeWorkers ||

            previous.twr.registeredWorkers !=
            current.twr.registeredWorkers ||

            previous.twr.rejectedWorkers !=
            current.twr.rejectedWorkers ||

            previous.twr.disconnectedWorkers !=
            current.twr.disconnectedWorkers ||

            previous.twr.observedHeartbeats !=
            current.twr.observedHeartbeats ||

            previous.twr.observedResults !=
            current.twr.observedResults ||

            previous.twr.acceptedResults !=
            current.twr.acceptedResults ||

            previous.twr.rejectedResults !=
            current.twr.rejectedResults ||

            previous.twr.releasedWorkers !=
            current.twr.releasedWorkers ||

            previous.twr.recoveredRequests !=
            current.twr.recoveredRequests ||

            previous.twr.lastError !=
            current.twr.lastError ||

            previous.td.running !=
            current.td.running ||

            previous.td.successfulAssignments !=
            current.td.successfulAssignments ||

            previous.td.retryCycles !=
            current.td.retryCycles ||

            previous.td.lastError !=
            current.td.lastError ||

            previous.to.running !=
            current.to.running ||

            previous.to.sentResponses !=
            current.to.sentResponses ||

            previous.to.skippedResponses !=
            current.to.skippedResponses ||

            previous.to.failedResponses !=
            current.to.failedResponses ||

            previous.to.lastError !=
            current.to.lastError ||

            previous.tm.running !=
            current.tm.running ||

            previous.tm.detectedCandidates !=
            current.tm.detectedCandidates ||

            previous.tm.expiredWorkers !=
            current.tm.expiredWorkers ||

            previous.tm.skippedCandidates !=
            current.tm.skippedCandidates ||

            previous.tm.lastError !=
            current.tm.lastError;
    }

    // Prints subsystem and registry statistics.
    void printStatistics(
        const SystemStatistics& statistics,
        RequestRegistry& requests,
        WorkerRegistry& workers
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

            << "\n[TUR]\n"

            << "Pending connections: "
            << tur.pendingConnections << "\n"

            << "Active users: "
            << tur.activeUsers << "\n"

            << "Handed-off workers: "
            << tur.handedOffWorkers << "\n"

            << "Accepted requests: "
            << tur.observedRequests << "\n"

            << "Rejected connections: "
            << tur.rejectedConnections << "\n"

            << "Last error: "
            << tur.lastError << "\n"

            << "\n[TWR]\n"

            << "Active worker connections: "
            << twr.activeWorkers << "\n"

            << "Registered worker sessions: "
            << twr.registeredWorkers << "\n"

            << "Disconnected workers: "
            << twr.disconnectedWorkers << "\n"

            << "Rejected workers: "
            << twr.rejectedWorkers << "\n"

            << "Observed heartbeats: "
            << twr.observedHeartbeats << "\n"

            << "Observed results: "
            << twr.observedResults << "\n"

            << "Accepted results: "
            << twr.acceptedResults << "\n"

            << "Rejected results: "
            << twr.rejectedResults << "\n"

            << "Released workers: "
            << twr.releasedWorkers << "\n"

            << "Recovered requests: "
            << twr.recoveredRequests << "\n"

            << "Last error: "
            << twr.lastError << "\n"

            << "\n[TD]\n"

            << "Running: "
            << (td.running ? "YES" : "NO") << "\n"

            << "Successful assignments: "
            << td.successfulAssignments << "\n"

            << "Idle cycles: "
            << td.idleCycles << "\n"

            << "Retry cycles: "
            << td.retryCycles << "\n"

            << "Request waits: "
            << td.requestWaits << "\n"

            << "Worker waits: "
            << td.workerWaits << "\n"

            << "Total ASSIGN bytes sent: "
            << td.totalBytesSent << "\n"

            << "HIGH counter: "
            << td.highCount << "\n"

            << "MEDIUM counter: "
            << td.mediumCount << "\n"

            << "Last error: "
            << td.lastError << "\n"

            << "\n[TO]\n"

            << "Running: "
            << (to.running ? "YES" : "NO") << "\n"

            << "Sent responses: "
            << to.sentResponses << "\n"

            << "Skipped disconnected responses: "
            << to.skippedResponses << "\n"

            << "Failed responses: "
            << to.failedResponses << "\n"

            << "Idle cycles: "
            << to.idleCycles << "\n"

            << "Total RESPONSE bytes sent: "
            << to.totalBytesSent << "\n"

            << "Last LB request ID: "
            << to.lastResult.lbRequestId << "\n"

            << "Last client request ID: "
            << to.lastResult.clientRequestId << "\n"

            << "Last user session ID: "
            << to.lastResult.userSessionId << "\n"

            << "Last transport error: "
            << to.lastTransportError << "\n"

            << "Last error: "
            << to.lastError << "\n"

            << "\n[TM]\n"

            << "Running: "
            << (tm.running ? "YES" : "NO") << "\n"

            << "Scan interval: "
            << WorkerMonitorThread::DEFAULT_SCAN_INTERVAL_MS
            << " ms\n"

            << "Heartbeat timeout: "
            << Constants::HEARTBEAT_TIMEOUT_MS
            << " ms\n"

            << "Scan cycles: "
            << tm.scanCycles << "\n"

            << "Detected candidates: "
            << tm.detectedCandidates << "\n"

            << "Expired workers: "
            << tm.expiredWorkers << "\n"

            << "Skipped candidates: "
            << tm.skippedCandidates << "\n"

            << "Last expired worker ID: "
            << tm.lastExpiredWorkerId << "\n"

            << "Last expired session ID: "
            << tm.lastExpiredSessionId << "\n"

            << "Last error: "
            << tm.lastError << "\n"

            << "\n[REQUEST REGISTRY]\n"

            << "Stored requests: "
            << requests.size() << "\n"

            << "QH (HIGH): "
            << requests.getQueueSize(
                Priority::HIGH) << "\n"

            << "QM (MEDIUM): "
            << requests.getQueueSize(
                Priority::MEDIUM) << "\n"

            << "QL (LOW): "
            << requests.getQueueSize(
                Priority::LOW) << "\n"

            << "Response Queue items: "
            << requests.getResponseQueueSize()
            << "\n"

            << "\n[WORKER REGISTRY]\n"

            << "Stored worker records: "
            << workers.size() << "\n"

            << "Active workers: "
            << workers.getActiveWorkerCount()
            << "\n"

            << "Free workers: "
            << workers.getFreeWorkerCount()
            << "\n"

            << "Free Worker Queue items: "
            << workers.getFreeQueueSize()
            << "\n"

            << "================================\n";
    }

    // Reports a component startup result.
    bool reportStartResult(
        const char* component,
        int result
    )
    {
        if (result != 0)
        {
            std::cerr
                << "[ERROR] "
                << component
                << " startup failed. Error: "
                << result << "\n";

            return false;
        }

        std::cout
            << "[LB] "
            << component
            << " thread started successfully.\n";

        return true;
    }

    // Reports a component shutdown result.
    void reportStopResult(
        const char* component,
        int result,
        int& exitCode
    )
    {
        if (result != 0)
        {
            std::cerr
                << "[ERROR] "
                << component
                << " shutdown failed. Error: "
                << result << "\n";

            exitCode = 1;
        }
        else
        {
            std::cout
                << "[LB] "
                << component
                << " thread stopped.\n";
        }
    }

    // Stops all functional threads before destroying resources.
    // Complete request draining is implemented in phase 12.
    int stopSystem(
        TurReceiver& tur,
        TwrReceiver& twr,
        DispatcherThread& td,
        ResponseThread& to,
        WorkerMonitorThread& tm,
        ConnectionHandoff& handoff
    )
    {
        int exitCode = 0;

        // STEP 1: Prevent new assignments.
        std::cout
            << "[LB] Stopping TD thread...\n";

        reportStopResult(
            "TD",
            td.stop(),
            exitCode
        );

        // STEP 2: Stop automatic timeout recovery.
        std::cout
            << "[LB] Stopping TM thread...\n";

        reportStopResult(
            "TM",
            tm.stop(),
            exitCode
        );

        // STEP 3: Stop outgoing responses.
        std::cout
            << "[LB] Stopping TO thread...\n";

        reportStopResult(
            "TO",
            to.stop(),
            exitCode
        );

        // STEP 4: Stop accepting connections and requests.
        std::cout
            << "[LB] Stopping TUR thread...\n";

        reportStopResult(
            "TUR",
            tur.stop(),
            exitCode
        );

        handoff.seal();

        std::cout
            << "[LB] Connection handoff sealed.\n";

        // STEP 5: Close worker connections.
        std::cout
            << "[LB] Stopping TWR thread...\n";

        reportStopResult(
            "TWR",
            twr.stop(),
            exitCode
        );

        return exitCode;
    }

    // Reports a runtime component error.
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

        std::cerr
            << "[ERROR] "
            << component
            << " internal failure. Error: "
            << error << "\n";

        return false;
    }

    // Checks the health of all system components.
    bool checkSystemHealth(
        const SystemStatistics& statistics,
        RequestRegistry& requests,
        WorkerRegistry& workers
    )
    {
        return
            checkComponent(
                "TUR",
                statistics.tur.lastError) &&

            checkComponent(
                "TWR",
                statistics.twr.lastError) &&

            checkComponent(
                "TD",
                statistics.td.lastError,
                statistics.td.running) &&

            checkComponent(
                "TO",
                statistics.to.lastError,
                statistics.to.running) &&

            checkComponent(
                "TM",
                statistics.tm.lastError,
                statistics.tm.running) &&

            checkComponent(
                "Request Registry",
                requests.getFatalError()) &&

            checkComponent(
                "Worker Registry",
                workers.getFatalError());
    }

    // Runs the complete Load Balancer subsystem.
    int runServer()
    {
        // STEP 1: Initialize shared registries.
        RequestRegistry requestRegistry;

        if (!requestRegistry.isValid())
        {
            std::cerr
                << "[ERROR] Request Registry initialization failed."
                << " Error: "
                << requestRegistry.getFatalError()
                << "\n";

            return 1;
        }

        WorkerRegistry workerRegistry;

        if (!workerRegistry.isValid())
        {
            std::cerr
                << "[ERROR] Worker Registry initialization failed."
                << " Error: "
                << workerRegistry.getFatalError()
                << "\n";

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
            << "[LB] semFreeWorkers initialized.\n";

        // Shared resources outlive all functional threads.
        ConnectionHandoff handoff;

        WorkerRecoveryContext recoveryContext(
            workerRegistry,
            requestRegistry
        );

        TurReceiver tur(
            handoff,
            requestRegistry
        );

        TwrReceiver twr(
            handoff,
            workerRegistry,
            requestRegistry
        );

        DispatcherThread td(
            requestRegistry,
            workerRegistry
        );

        ResponseThread to(
            requestRegistry
        );

        WorkerMonitorThread tm(
            workerRegistry,
            WorkerRecoveryContext::handleTimeout,
            &recoveryContext
        );

        // STEP 2: Start all five Load Balancer threads.
        // Start TD last so recovery and output are available.
        const bool started =
            reportStartResult(
                "TWR",
                twr.start()) &&

            reportStartResult(
                "TUR",
                tur.start(
                    "0.0.0.0",
                    Constants::SERVER_PORT)) &&

            reportStartResult(
                "TO",
                to.start()) &&

            reportStartResult(
                "TM",
                tm.start()) &&

            reportStartResult(
                "TD",
                td.start());

        if (!started)
        {
            stopSystem(
                tur,
                twr,
                td,
                to,
                tm,
                handoff
            );

            return 1;
        }

        std::cout
            << "[LB] Listening on port "
            << tur.getPort() << ".\n"

            << "[LB] Maximum TUR connections: "
            << TurReceiver::MAX_CONNECTIONS
            << "\n"

            << "[LB] Maximum TWR workers: "
            << TwrReceiver::MAX_WORKERS
            << "\n"

            << "[LB] Maximum stored requests: "
            << RequestRegistry::MAX_REQUESTS
            << "\n"

            << "[LB] Priority scheduling enabled.\n"
            << "[LB] RESULT processing enabled.\n"
            << "[LB] Automatic worker release enabled.\n"
            << "[LB] RESPONSE delivery enabled.\n"
            << "[LB] Heartbeat monitoring enabled.\n"
            << "[LB] Automatic request recovery enabled.\n"
            << "[LB] Automatic request reassignment enabled.\n"

            << "[LB] Heartbeat timeout: "
            << Constants::HEARTBEAT_TIMEOUT_MS
            << " ms\n"

            << "[LB] Monitor scan interval: "
            << WorkerMonitorThread::DEFAULT_SCAN_INTERVAL_MS
            << " ms\n"

            << "[LB] Server is running.\n"
            << "[LB] Press Ctrl+C to stop the server.\n";

        int exitCode = 0;

        SystemStatistics previous =
            getStatistics(
                tur,
                twr,
                td,
                to,
                tm
            );

        printStatistics(
            previous,
            requestRegistry,
            workerRegistry
        );

        // STEP 3: Monitor all functional threads.
        while (!isShutdownRequested())
        {
            const SystemStatistics current =
                getStatistics(
                    tur,
                    twr,
                    td,
                    to,
                    tm
                );

            if (statisticsChanged(previous, current))
            {
                printStatistics(
                    current,
                    requestRegistry,
                    workerRegistry
                );

                previous = current;
            }

            if (!checkSystemHealth(
                current,
                requestRegistry,
                workerRegistry))
            {
                exitCode = 1;

                break;
            }

            Sleep(100);
        }

        std::cout
            << "\n[LB] Shutdown requested.\n";

        // STEP 4: Stop and join all system threads.
        if (stopSystem(
            tur,
            twr,
            td,
            to,
            tm,
            handoff) != 0)
        {
            exitCode = 1;
        }

        // STEP 5: Print final diagnostics.
        printStatistics(
            getStatistics(
                tur,
                twr,
                td,
                to,
                tm
            ),
            requestRegistry,
            workerRegistry
        );

        if (!handoff.isEmpty())
        {
            std::cerr
                << "[ERROR] Connection handoff is not empty.\n";

            exitCode = 1;
        }
        else
        {
            std::cout
                << "[LB] Connection handoff is empty.\n";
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
            << requestRegistry.getResponseQueueSize()
            << "\n"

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
        std::cerr
            << "[ERROR] Winsock initialization failed."
            << " Error: "
            << result << "\n";

        return 1;
    }

    std::cout
        << "[LB] Winsock initialized successfully.\n";

    if (!SetConsoleCtrlHandler(
        consoleControlHandler,
        TRUE))
    {
        std::cerr
            << "[ERROR] Console handler registration failed."
            << " Error: "
            << GetLastError() << "\n";

        return 1;
    }

    int exitCode = runServer();

    result = winsock.cleanup();

    if (result != 0)
    {
        std::cerr
            << "[ERROR] Winsock cleanup failed."
            << " Error: "
            << result << "\n";

        exitCode = 1;
    }
    else
    {
        std::cout
            << "[LB] Winsock resources released.\n";
    }

    SetConsoleCtrlHandler(
        consoleControlHandler,
        FALSE
    );

    if (exitCode == 0)
    {
        std::cout
            << "[LB] Server stopped successfully.\n";
    }

    return exitCode;
}