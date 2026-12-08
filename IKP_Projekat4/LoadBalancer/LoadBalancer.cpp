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

    // Checks whether shutdown was requested.
    bool isShutdownRequested()
    {
        return InterlockedCompareExchange(
            &shutdownRequested,
            0,
            0
        ) != 0;
    }

    // Detects changes in TUR statistics.
    bool turStatisticsChanged(
        const TurStatistics& previous,
        const TurStatistics& current
    )
    {
        return
            previous.pendingConnections !=
            current.pendingConnections ||

            previous.activeUsers !=
            current.activeUsers ||

            previous.handedOffWorkers !=
            current.handedOffWorkers ||

            previous.observedRequests !=
            current.observedRequests ||

            previous.rejectedConnections !=
            current.rejectedConnections ||

            previous.lastError !=
            current.lastError;
    }

    // Detects changes in TWR statistics.
    bool twrStatisticsChanged(
        const TwrStatistics& previous,
        const TwrStatistics& current
    )
    {
        return
            previous.activeWorkers !=
            current.activeWorkers ||

            previous.registeredWorkers !=
            current.registeredWorkers ||

            previous.rejectedWorkers !=
            current.rejectedWorkers ||

            previous.disconnectedWorkers !=
            current.disconnectedWorkers ||

            previous.observedHeartbeats !=
            current.observedHeartbeats ||

            previous.observedResults !=
            current.observedResults ||

            previous.acceptedResults !=
            current.acceptedResults ||

            previous.rejectedResults !=
            current.rejectedResults ||

            previous.releasedWorkers !=
            current.releasedWorkers ||

            previous.lastError !=
            current.lastError;
    }

    // Detects relevant changes in TD statistics.
    bool tdStatisticsChanged(
        const DispatcherStatistics& previous,
        const DispatcherStatistics& current
    )
    {
        return
            previous.running !=
            current.running ||

            previous.successfulAssignments !=
            current.successfulAssignments ||

            previous.retryCycles !=
            current.retryCycles ||

            previous.lastError !=
            current.lastError;
    }

    // Detects relevant changes in TO statistics.
    bool toStatisticsChanged(
        const ResponseThreadStatistics& previous,
        const ResponseThreadStatistics& current
    )
    {
        return
            previous.running !=
            current.running ||

            previous.sentResponses !=
            current.sentResponses ||

            previous.skippedResponses !=
            current.skippedResponses ||

            previous.failedResponses !=
            current.failedResponses ||

            previous.lastError !=
            current.lastError;
    }

    // Prints subsystem and registry statistics.
    void printStatistics(
        const TurStatistics& tur,
        const TwrStatistics& twr,
        const DispatcherStatistics& td,
        const ResponseThreadStatistics& to,
        RequestRegistry& requests,
        WorkerRegistry& workers
    )
    {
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

            << "Last error: "
            << twr.lastError << "\n"

            << "\n[TD]\n"

            << "Running: "
            << (td.running ? "YES" : "NO")
            << "\n"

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
            << (to.running ? "YES" : "NO")
            << "\n"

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
                << " shutdown failed."
                << " Error: "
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

    // Stops all threads before resource destruction.
    // Full request draining is implemented in phase 12.
    int stopSystem(
        TurReceiver& tur,
        TwrReceiver& twr,
        DispatcherThread& td,
        ResponseThread& to,
        ConnectionHandoff& handoff
    )
    {
        int exitCode = 0;

        // Stop dispatching before worker socket closure.
        std::cout
            << "[LB] Stopping TD thread...\n";

        reportStopResult(
            "TD",
            td.stop(),
            exitCode
        );

        // Stop outgoing responses before user socket closure.
        std::cout
            << "[LB] Stopping TO thread...\n";

        reportStopResult(
            "TO",
            to.stop(),
            exitCode
        );

        // Stop accepting connections and requests.
        std::cout
            << "[LB] Stopping TUR thread...\n";

        reportStopResult(
            "TUR",
            tur.stop(),
            exitCode
        );

        // Prevent additional connection handoffs.
        handoff.seal();

        std::cout
            << "[LB] Connection handoff sealed.\n";

        // Close worker connections and pending handoffs.
        std::cout
            << "[LB] Stopping TWR thread...\n";

        reportStopResult(
            "TWR",
            twr.stop(),
            exitCode
        );

        return exitCode;
    }

    // Runs the Load Balancer subsystem.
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

        // Shared resources outlive all system threads.
        ConnectionHandoff handoff;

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

        // STEP 2: Start TWR.
        int result =
            twr.start();

        if (result != 0)
        {
            std::cerr
                << "[ERROR] TWR startup failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[LB] TWR thread started successfully.\n";

        // STEP 3: Start TUR and the TCP listener.
        result = tur.start(
            "0.0.0.0",
            Constants::SERVER_PORT
        );

        if (result != 0)
        {
            std::cerr
                << "[ERROR] TUR startup failed."
                << " Error: "
                << result << "\n";

            stopSystem(
                tur,
                twr,
                td,
                to,
                handoff
            );

            return 1;
        }

        std::cout
            << "[LB] TUR thread started successfully.\n";

        // STEP 4: Start TO before request dispatching.
        result =
            to.start();

        if (result != 0)
        {
            std::cerr
                << "[ERROR] TO startup failed."
                << " Error: "
                << result << "\n";

            stopSystem(
                tur,
                twr,
                td,
                to,
                handoff
            );

            return 1;
        }

        std::cout
            << "[LB] TO thread started successfully.\n";

        // STEP 5: Start TD.
        result =
            td.start();

        if (result != 0)
        {
            std::cerr
                << "[ERROR] TD startup failed."
                << " Error: "
                << result << "\n";

            stopSystem(
                tur,
                twr,
                td,
                to,
                handoff
            );

            return 1;
        }

        std::cout
            << "[LB] TD thread started successfully.\n"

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

            << "[LB] Server is running.\n"
            << "[LB] Press Ctrl+C to stop the server.\n";

        int exitCode = 0;

        TurStatistics previousTur =
            tur.getStatistics();

        TwrStatistics previousTwr =
            twr.getStatistics();

        DispatcherStatistics previousTd =
            td.getStatistics();

        ResponseThreadStatistics previousTo =
            to.getStatistics();

        printStatistics(
            previousTur,
            previousTwr,
            previousTd,
            previousTo,
            requestRegistry,
            workerRegistry
        );

        // STEP 6: Monitor system health.
        while (!isShutdownRequested())
        {
            const TurStatistics currentTur =
                tur.getStatistics();

            const TwrStatistics currentTwr =
                twr.getStatistics();

            const DispatcherStatistics currentTd =
                td.getStatistics();

            const ResponseThreadStatistics currentTo =
                to.getStatistics();

            if (turStatisticsChanged(
                previousTur,
                currentTur) ||

                twrStatisticsChanged(
                    previousTwr,
                    currentTwr) ||

                tdStatisticsChanged(
                    previousTd,
                    currentTd) ||

                toStatisticsChanged(
                    previousTo,
                    currentTo))
            {
                printStatistics(
                    currentTur,
                    currentTwr,
                    currentTd,
                    currentTo,
                    requestRegistry,
                    workerRegistry
                );

                previousTur =
                    currentTur;

                previousTwr =
                    currentTwr;

                previousTd =
                    currentTd;

                previousTo =
                    currentTo;
            }

            if (currentTur.lastError != 0)
            {
                std::cerr
                    << "[ERROR] TUR internal failure."
                    << " Error: "
                    << currentTur.lastError
                    << "\n";

                exitCode = 1;

                break;
            }

            if (currentTwr.lastError != 0)
            {
                std::cerr
                    << "[ERROR] TWR internal failure."
                    << " Error: "
                    << currentTwr.lastError
                    << "\n";

                exitCode = 1;

                break;
            }

            if (currentTd.lastError != 0 ||
                !currentTd.running)
            {
                std::cerr
                    << "[ERROR] TD internal failure."
                    << " Error: "
                    << currentTd.lastError
                    << "\n";

                exitCode = 1;

                break;
            }

            if (currentTo.lastError != 0 ||
                !currentTo.running)
            {
                std::cerr
                    << "[ERROR] TO internal failure."
                    << " Error: "
                    << currentTo.lastError
                    << "\n";

                exitCode = 1;

                break;
            }

            const int requestError =
                requestRegistry.getFatalError();

            if (requestError != 0)
            {
                std::cerr
                    << "[ERROR] Request Registry failure."
                    << " Error: "
                    << requestError << "\n";

                exitCode = 1;

                break;
            }

            const int workerError =
                workerRegistry.getFatalError();

            if (workerError != 0)
            {
                std::cerr
                    << "[ERROR] Worker Registry failure."
                    << " Error: "
                    << workerError << "\n";

                exitCode = 1;

                break;
            }

            Sleep(100);
        }

        std::cout
            << "\n[LB] Shutdown requested.\n";

        // STEP 7: Stop all system threads.
        if (stopSystem(
            tur,
            twr,
            td,
            to,
            handoff) != 0)
        {
            exitCode = 1;
        }

        // STEP 8: Print final statistics.
        printStatistics(
            tur.getStatistics(),
            twr.getStatistics(),
            td.getStatistics(),
            to.getStatistics(),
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

    int result =
        winsock.initialize();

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

    int exitCode =
        runServer();

    result =
        winsock.cleanup();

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