#pragma once

#include <winsock2.h>
#include <Windows.h>
#include <cstdint>

#include "MessageIO.h"

// Contains synchronized worker processing statistics.
struct WorkerProcessingStatistics
{
    bool running = false;
    bool peerClosed = false;

    uint64_t receivedAssignments = 0;
    uint64_t processedAssignments = 0;
    uint64_t sentResults = 0;
    uint64_t totalBytesSent = 0;

    uint64_t lastRequestId = 0;
    uint64_t lastAttemptId = 0;

    int shutdownError = 0;
    int lastError = 0;
};

// Owns the worker processing thread.
// The socket, send lock and optional shared send error
// are borrowed and must outlive the thread.
//
// All access to sharedSendError must be protected
// by the same send critical section.
class WorkerProcessingThread
{
public:
    WorkerProcessingThread(
        SOCKET socketHandle,
        CRITICAL_SECTION& sendLock,
        int* sharedSendError = nullptr
    ) noexcept;

    ~WorkerProcessingThread() noexcept;

    WorkerProcessingThread(
        const WorkerProcessingThread&
    ) = delete;

    WorkerProcessingThread& operator=(
        const WorkerProcessingThread&
        ) = delete;

    WorkerProcessingThread(
        WorkerProcessingThread&&
    ) = delete;

    WorkerProcessingThread& operator=(
        WorkerProcessingThread&&
        ) = delete;

    // Starts TP on a connected non-blocking socket.
    // Each object supports one successful startup.
    int start(
        uint32_t sendTimeoutMs = 2000
    ) noexcept;

    // Signals shutdown and joins TP.
    int stop() noexcept;

    // Returns a synchronized statistics snapshot.
    WorkerProcessingStatistics getStatistics()
        noexcept;

private:
    SOCKET socket_;

    CRITICAL_SECTION& sendLock_;

    // Shared terminal transmission error.
    int* sharedSendError_;

    HANDLE stopEvent_ = nullptr;
    HANDLE thread_ = nullptr;

    bool started_ = false;

    uint32_t sendTimeoutMs_ = 2000;

    WorkerProcessingStatistics workingStatistics_;
    WorkerProcessingStatistics publishedStatistics_;

    CRITICAL_SECTION statisticsLock_;

    static unsigned __stdcall threadEntry(
        void* parameter
    );

    unsigned run() noexcept;

    int waitForReadable() noexcept;

    int processMessage(
        MessageReceiver& receiver
    );

    // Reads the shared error under CS_SEND.
    int getSharedSendError() noexcept;

    void publishStatistics() noexcept;
};