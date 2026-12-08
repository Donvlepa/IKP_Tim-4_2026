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

namespace
{
    constexpr const char* SERVER_ADDRESS =
        "127.0.0.1";

    volatile LONG shutdownRequested = 0;

    // Owns the shared worker send critical section.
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

            // Prevent unsigned integer overflow.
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

    // Prints worker processing statistics.
    void printStatistics(
        const WorkerProcessingStatistics& statistics
    )
    {
        std::cout
            << "\n================================\n"
            << "      WORKER STATISTICS\n"
            << "================================\n"

            << "TP running: "
            << (statistics.running
                ? "YES"
                : "NO")
            << "\n"

            << "Received assignments: "
            << statistics.receivedAssignments
            << "\n"

            << "Processed assignments: "
            << statistics.processedAssignments
            << "\n"

            << "Sent results: "
            << statistics.sentResults
            << "\n"

            << "Total RESULT bytes sent: "
            << statistics.totalBytesSent
            << "\n"

            << "Last request ID: "
            << statistics.lastRequestId
            << "\n"

            << "Last attempt ID: "
            << statistics.lastAttemptId
            << "\n"

            << "Peer closed: "
            << (statistics.peerClosed
                ? "YES"
                : "NO")
            << "\n"

            << "Last error: "
            << statistics.lastError
            << "\n"

            << "================================\n";
    }

    // Runs the worker subsystem.
    int runWorker(uint64_t workerId)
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

        // STEP 2: Register the worker.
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

        // STEP 3: Initialize CS_SEND.
        WorkerSendLock sendLock;

        int exitCode = 0;

        {
            // STEP 4: Create and start TP.
            WorkerProcessingThread tp(
                client.getSocket(),
                sendLock.get()
            );

            result = tp.start();

            if (result != 0)
            {
                std::cerr
                    << "[ERROR] TP startup failed."
                    << " Error: "
                    << result << "\n";

                return 1;
            }

            std::cout
                << "[WR] TP thread started successfully.\n"
                << "[WR] Request processing enabled.\n"
                << "[WR] Heartbeat sending is not enabled yet.\n"
                << "[WR] Press Ctrl+C to stop the worker.\n";

            uint64_t previousResults = 0;

            // STEP 5: Monitor the processing thread.
            while (!isShutdownRequested())
            {
                const WorkerProcessingStatistics statistics =
                    tp.getStatistics();

                if (statistics.sentResults !=
                    previousResults)
                {
                    printStatistics(
                        statistics
                    );

                    previousResults =
                        statistics.sentResults;
                }

                if (!statistics.running)
                {
                    break;
                }

                Sleep(100);
            }

            // STEP 6: Stop TP and wait for completion.
            std::cout
                << "\n[WR] Stopping TP thread...\n";

            result = tp.stop();

            const WorkerProcessingStatistics finalStatistics =
                tp.getStatistics();

            printStatistics(
                finalStatistics
            );

            if (result != 0)
            {
                std::cerr
                    << "[ERROR] TP stopped with an error."
                    << " Error: "
                    << result << "\n";

                exitCode = 1;
            }
            else
            {
                std::cout
                    << "[WR] TP thread stopped successfully.\n";
            }

            if (finalStatistics.peerClosed)
            {
                std::cout
                    << "[WR] Load Balancer closed the connection.\n";
            }

            // TP is destroyed before the socket.
        }

        // STEP 7: Close the TCP connection.
        result = client.disconnect();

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

int main(int argc, char* argv[])
{
    std::cout
        << "================================\n"
        << "             WORKER             \n"
        << "================================\n\n";

    // STEP 1: Read the worker identifier.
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

    // STEP 2: Initialize Winsock.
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

    // STEP 3: Register the console shutdown handler.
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

    // STEP 4: Run the worker.
    int exitCode =
        runWorker(workerId);

    // STEP 5: Release Winsock resources.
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

    return exitCode;
}