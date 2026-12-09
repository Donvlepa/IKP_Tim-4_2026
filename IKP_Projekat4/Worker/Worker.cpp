#include "pch.h"

#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdint>
#include <cstddef>

#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "Payloads.h"
#include "Constants.h"
#include "WorkerProcessingThread.h"
#include "WorkerHeartbeatThread.h"

namespace
{
    constexpr const char* SERVER_ADDRESS =
        "127.0.0.1";

    volatile LONG shutdownRequested = 0;

    // Owns the shared worker sending critical section.
    class WorkerSendLock
    {
    public:
        WorkerSendLock() noexcept
        {
            InitializeCriticalSection(
                &lock_
            );
        }

        ~WorkerSendLock() noexcept
        {
            DeleteCriticalSection(
                &lock_
            );
        }

        WorkerSendLock(
            const WorkerSendLock&
        ) = delete;

        WorkerSendLock& operator=(
            const WorkerSendLock&
            ) = delete;

        CRITICAL_SECTION& get() noexcept
        {
            return lock_;
        }

    private:
        CRITICAL_SECTION lock_;
    };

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

    // Parses a positive 64-bit worker identifier.
    bool parseWorkerId(
        const char* argument,
        uint64_t& workerId
    )
    {
        if (argument == nullptr ||
            argument[0] == '\0')
        {
            return false;
        }

        uint64_t value = 0;

        for (const char* current = argument;
            *current != '\0';
            ++current)
        {
            if (*current < '0' ||
                *current > '9')
            {
                return false;
            }

            const uint64_t digit =
                static_cast<uint64_t>(
                    *current - '0'
                    );

            if (value >
                (UINT64_MAX - digit) / 10)
            {
                return false;
            }

            value =
                value * 10 + digit;
        }

        if (value == 0)
        {
            return false;
        }

        workerId = value;

        return true;
    }

    // Prints processing and heartbeat statistics.
    void printStatistics(
        const WorkerProcessingStatistics& tp,
        const WorkerHeartbeatStatistics& thb
    )
    {
        std::cout
            << "\n================================\n"
            << "      WORKER STATISTICS\n"
            << "================================\n"

            << "\n[TP]\n"

            << "TP running: "
            << (tp.running ? "YES" : "NO")
            << "\n"

            << "Received assignments: "
            << tp.receivedAssignments
            << "\n"

            << "Processed assignments: "
            << tp.processedAssignments
            << "\n"

            << "Sent results: "
            << tp.sentResults
            << "\n"

            << "Total RESULT bytes sent: "
            << tp.totalBytesSent
            << "\n"

            << "Last request ID: "
            << tp.lastRequestId
            << "\n"

            << "Last attempt ID: "
            << tp.lastAttemptId
            << "\n"

            << "Peer closed: "
            << (tp.peerClosed ? "YES" : "NO")
            << "\n"

            << "Shutdown error: "
            << tp.shutdownError
            << "\n"

            << "Last error: "
            << tp.lastError
            << "\n"

            << "\n[THB]\n"

            << "THB running: "
            << (thb.running ? "YES" : "NO")
            << "\n"

            << "Heartbeat interval: "
            << Constants::HEARTBEAT_INTERVAL_MS
            << " ms\n"

            << "Sent heartbeats: "
            << thb.sentHeartbeats
            << "\n"

            << "Total HEARTBEAT bytes sent: "
            << thb.totalBytesSent
            << "\n"

            << "Last heartbeat at: "
            << thb.lastHeartbeatAtMs
            << " ms\n"

            << "Shutdown error: "
            << thb.shutdownError
            << "\n"

            << "Last error: "
            << thb.lastError
            << "\n"

            << "================================\n";
    }

    // Reports the outcome of a thread shutdown.
    void reportStopResult(
        const char* threadName,
        int result,
        int& exitCode
    )
    {
        if (result != 0)
        {
            std::cerr
                << "[ERROR] "
                << threadName
                << " stopped with an error."
                << " Error: "
                << result << "\n";

            exitCode = 1;
        }
        else
        {
            std::cout
                << "[WR] "
                << threadName
                << " thread stopped successfully.\n";
        }
    }

    // Runs both functional worker threads.
    int runWorker(
        uint64_t workerId
    )
    {
        // STEP 1: Connect to the Load Balancer.
        TcpClient client;

        std::cout
            << "[WR] Connecting to "
            << SERVER_ADDRESS << ":"
            << Constants::SERVER_PORT
            << "...\n";

        int result =
            client.connectTo(
                SERVER_ADDRESS,
                Constants::SERVER_PORT
            );

        if (result != 0)
        {
            std::cerr
                << "[ERROR] Connection failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[WR] Connected to Load Balancer.\n";

        // STEP 2: Register the worker before starting threads.
        RegisterWrPayload registration;

        registration.workerId =
            workerId;

        std::size_t bytesSent = 0;

        result =
            MessageIO::sendMessage(
                client.getSocket(),
                registration,
                bytesSent
            );

        if (result != 0)
        {
            std::cerr
                << "[ERROR] Worker registration sending failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[WR] REGISTER_WR sent successfully.\n"

            << "[WR] Registration bytes: "
            << bytesSent << "\n";

        // STEP 3: Initialize shared sending resources.
        // Both resources must outlive TP and THB.
        WorkerSendLock sendLock;

        int sharedSendError = 0;

        int exitCode = 0;

        {
            WorkerProcessingThread tp(
                client.getSocket(),
                sendLock.get(),
                &sharedSendError
            );

            WorkerHeartbeatThread thb(
                client.getSocket(),
                sendLock.get(),
                &sharedSendError
            );

            // STEP 4: Start the processing thread.
            result =
                tp.start();

            if (result != 0)
            {
                std::cerr
                    << "[ERROR] TP startup failed."
                    << " Error: "
                    << result << "\n";

                return 1;
            }

            std::cout
                << "[WR] TP thread started successfully.\n";

            // STEP 5: Start the heartbeat thread.
            result =
                thb.start();

            if (result != 0)
            {
                std::cerr
                    << "[ERROR] THB startup failed."
                    << " Error: "
                    << result << "\n";

                reportStopResult(
                    "TP",
                    tp.stop(),
                    exitCode
                );

                return 1;
            }

            std::cout
                << "[WR] THB thread started successfully.\n"

                << "[WR] Request processing enabled.\n"

                << "[WR] Heartbeat sending enabled.\n"

                << "[WR] Heartbeat interval: "
                << Constants::HEARTBEAT_INTERVAL_MS
                << " ms\n"

                << "[WR] Press Ctrl+C to stop the worker.\n";

            WorkerProcessingStatistics previousTp =
                tp.getStatistics();

            WorkerHeartbeatStatistics previousThb =
                thb.getStatistics();

            printStatistics(
                previousTp,
                previousThb
            );

            // STEP 6: Monitor both worker threads.
            while (!isShutdownRequested())
            {
                const WorkerProcessingStatistics currentTp =
                    tp.getStatistics();

                const WorkerHeartbeatStatistics currentThb =
                    thb.getStatistics();

                if (currentTp.sentResults !=
                    previousTp.sentResults ||

                    currentThb.sentHeartbeats !=
                    previousThb.sentHeartbeats ||

                    currentTp.running !=
                    previousTp.running ||

                    currentThb.running !=
                    previousThb.running ||

                    currentTp.lastError !=
                    previousTp.lastError ||

                    currentThb.lastError !=
                    previousThb.lastError)
                {
                    printStatistics(
                        currentTp,
                        currentThb
                    );

                    previousTp =
                        currentTp;

                    previousThb =
                        currentThb;
                }

                // Either terminated thread ends the session.
                if (!currentTp.running ||
                    !currentThb.running ||

                    currentTp.lastError != 0 ||
                    currentThb.lastError != 0 ||

                    currentTp.shutdownError != 0 ||
                    currentThb.shutdownError != 0)
                {
                    break;
                }

                Sleep(100);
            }

            // STEP 7: Stop both threads before socket closure.
            std::cout
                << "\n[WR] Stopping THB thread...\n";

            reportStopResult(
                "THB",
                thb.stop(),
                exitCode
            );

            std::cout
                << "[WR] Stopping TP thread...\n";

            reportStopResult(
                "TP",
                tp.stop(),
                exitCode
            );

            const WorkerProcessingStatistics finalTp =
                tp.getStatistics();

            const WorkerHeartbeatStatistics finalThb =
                thb.getStatistics();

            printStatistics(
                finalTp,
                finalThb
            );

            if (finalTp.peerClosed)
            {
                std::cout
                    << "[WR] Load Balancer closed the connection.\n";
            }

            if (finalTp.shutdownError != 0 ||
                finalThb.shutdownError != 0)
            {
                exitCode = 1;
            }

            // Both threads are destroyed before
            // the shared resources and socket.
        }

        // STEP 8: Read shared error under CS_SEND.
        EnterCriticalSection(
            &sendLock.get()
        );

        const int finalSendError =
            sharedSendError;

        LeaveCriticalSection(
            &sendLock.get()
        );

        if (finalSendError != 0)
        {
            std::cerr
                << "[ERROR] Worker TCP stream failed."
                << " Error: "
                << finalSendError << "\n";

            exitCode = 1;
        }

        // STEP 9: Close the TCP connection.
        result =
            client.disconnect();

        if (result != 0)
        {
            std::cerr
                << "[ERROR] Worker cleanup failed."
                << " Error: "
                << result << "\n";

            exitCode = 1;
        }
        else
        {
            std::cout
                << "[WR] Disconnected from Load Balancer.\n";
        }

        return exitCode;
    }
}

int main(
    int argc,
    char* argv[]
)
{
    std::cout
        << "================================\n"
        << "             WORKER             \n"
        << "================================\n\n";

    uint64_t workerId = 1;

    if (argc > 2 ||

        (argc == 2 &&
            !parseWorkerId(
                argv[1],
                workerId)))
    {
        std::cerr
            << "[ERROR] Invalid worker identifier.\n"
            << "Usage: Worker.exe [workerId]\n";

        return 1;
    }

    std::cout
        << "[WR] Worker ID: "
        << workerId << "\n";

    // Initialize Winsock.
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
        << "[WR] Winsock initialized successfully.\n";

    // Register the console shutdown handler.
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

    // Execute the worker lifecycle.
    int exitCode =
        runWorker(workerId);

    // Release Winsock after thread and socket cleanup.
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
            << "[WR] Winsock resources released.\n";
    }

    SetConsoleCtrlHandler(
        consoleControlHandler,
        FALSE
    );

    if (exitCode == 0)
    {
        std::cout
            << "[WR] Worker stopped successfully.\n";
    }
    else
    {
        std::cerr
            << "[WR] Worker stopped with an error.\n";
    }

    return exitCode;
}