#include "pch.h"

#include <process.h>
#include <exception>

#include "WorkerProcessingThread.h"
#include "RequestProcessor.h"
#include "PayloadCodec.h"
#include "Constants.h"

#pragma comment(lib, "Ws2_32.lib")

namespace
{
    constexpr uint32_t RECEIVE_WAIT_MS = 50;

    // Protects complete TCP transmissions.
    class SendLockGuard
    {
    public:
        explicit SendLockGuard(
            CRITICAL_SECTION& lock
        ) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~SendLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        SendLockGuard(
            const SendLockGuard&
        ) = delete;

        SendLockGuard& operator=(
            const SendLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };
}

// Initializes worker processing resources.
WorkerProcessingThread::WorkerProcessingThread(
    SOCKET socketHandle,
    CRITICAL_SECTION& sendLock,
    int* sharedSendError
) noexcept
    : socket_(socketHandle),
    sendLock_(sendLock),
    sharedSendError_(sharedSendError)
{
    InitializeCriticalSection(
        &statisticsLock_
    );
}

// Stops TP before releasing resources.
WorkerProcessingThread::~WorkerProcessingThread()
noexcept
{
    stop();

    if (thread_ != nullptr ||
        stopEvent_ != nullptr)
    {
        std::terminate();
    }

    DeleteCriticalSection(
        &statisticsLock_
    );
}

// Starts the processing thread.
int WorkerProcessingThread::start(
    uint32_t sendTimeoutMs
) noexcept
{
    if (started_ ||
        thread_ != nullptr ||
        stopEvent_ != nullptr)
    {
        return WSAEALREADY;
    }

    if (socket_ == INVALID_SOCKET)
    {
        return WSAENOTSOCK;
    }

    if (sendTimeoutMs == 0 ||
        sendTimeoutMs == INFINITE)
    {
        return WSAEINVAL;
    }

    stopEvent_ = CreateEventW(
        nullptr,
        TRUE,
        FALSE,
        nullptr
    );

    if (stopEvent_ == nullptr)
    {
        return static_cast<int>(
            GetLastError()
            );
    }

    sendTimeoutMs_ =
        sendTimeoutMs;

    workingStatistics_ =
        WorkerProcessingStatistics{};

    workingStatistics_.running =
        true;

    publishStatistics();

    const uintptr_t threadHandle =
        _beginthreadex(
            nullptr,
            0,
            threadEntry,
            this,
            0,
            nullptr
        );

    if (threadHandle == 0)
    {
        workingStatistics_.running =
            false;

        publishStatistics();

        if (!CloseHandle(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        stopEvent_ = nullptr;

        return WSAENOBUFS;
    }

    thread_ =
        reinterpret_cast<HANDLE>(
            threadHandle
            );

    started_ = true;

    return 0;
}

// Signals shutdown and joins TP.
int WorkerProcessingThread::stop() noexcept
{
    if (thread_ != nullptr)
    {
        if (!SetEvent(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        const DWORD waitResult =
            WaitForSingleObject(
                thread_,
                INFINITE
            );

        if (waitResult != WAIT_OBJECT_0)
        {
            return waitResult == WAIT_FAILED
                ? static_cast<int>(
                    GetLastError()
                    )
                : ERROR_INVALID_DATA;
        }

        if (!CloseHandle(thread_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        thread_ = nullptr;
    }

    if (stopEvent_ != nullptr)
    {
        if (!CloseHandle(stopEvent_))
        {
            return static_cast<int>(
                GetLastError()
                );
        }

        stopEvent_ = nullptr;
    }

    return getStatistics().lastError;
}

// Returns a consistent statistics snapshot.
WorkerProcessingStatistics
WorkerProcessingThread::getStatistics() noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    const WorkerProcessingStatistics statistics =
        publishedStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );

    return statistics;
}

// Publishes thread-owned statistics.
void WorkerProcessingThread::publishStatistics()
noexcept
{
    EnterCriticalSection(
        &statisticsLock_
    );

    publishedStatistics_ =
        workingStatistics_;

    LeaveCriticalSection(
        &statisticsLock_
    );
}

// Reads the shared terminal send error.
int WorkerProcessingThread::getSharedSendError()
noexcept
{
    if (sharedSendError_ == nullptr)
    {
        return 0;
    }

    SendLockGuard guard(sendLock_);

    return *sharedSendError_;
}

// Windows thread entry point.
unsigned __stdcall WorkerProcessingThread::threadEntry(
    void* parameter
)
{
    WorkerProcessingThread* processing =
        static_cast<WorkerProcessingThread*>(
            parameter
            );

    return processing->run();
}

// Waits for incoming TCP data.
int WorkerProcessingThread::waitForReadable()
noexcept
{
    fd_set readSet;

    FD_ZERO(&readSet);

    FD_SET(socket_, &readSet);

    timeval timeout = {};

    timeout.tv_sec =
        static_cast<long>(
            RECEIVE_WAIT_MS / 1000
            );

    timeout.tv_usec =
        static_cast<long>(
            (RECEIVE_WAIT_MS % 1000) * 1000
            );

    const int result =
        select(
            0,
            &readSet,
            nullptr,
            nullptr,
            &timeout
        );

    if (result == SOCKET_ERROR)
    {
        return WSAGetLastError();
    }

    return 0;
}

// Processes one complete ASSIGN message.
int WorkerProcessingThread::processMessage(
    MessageReceiver& receiver
)
{
    // STEP 1: Retrieve the current message.
    MessageHeader header = {};

    const uint8_t* data = nullptr;

    if (!receiver.getMessage(
        header,
        data))
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 2: Validate the message type and version.
    if (header.type != MessageType::ASSIGN ||

        header.version !=
        Constants::PROTOCOL_VERSION)
    {
        return ERROR_INVALID_DATA;
    }

    AssignPayload assignment;

    if (!PayloadCodec::deserializeAssign(
        data,
        header.length,
        assignment))
    {
        return ERROR_INVALID_DATA;
    }

    ++workingStatistics_.receivedAssignments;

    // STEP 3: Process the assignment.
    uint8_t output[
        RequestProcessor::RESULT_SIZE
    ] = {};

        ResultPayload result;

        if (!RequestProcessor::processAssignment(
            assignment,
            output,
            sizeof(output),
            result))
        {
            return ERROR_INVALID_DATA;
        }

        ++workingStatistics_.processedAssignments;

        workingStatistics_.lastRequestId =
            result.lbRequestId;

        workingStatistics_.lastAttemptId =
            result.attemptId;

        // STEP 4: Consume the processed ASSIGN.
        if (!receiver.consumeMessage())
        {
            return ERROR_INVALID_DATA;
        }

        std::size_t bytesSent = 0;

        // STEP 5: Protect the entire RESULT transmission.
        {
            SendLockGuard guard(sendLock_);

            // A heartbeat failure invalidates the shared stream.
            if (sharedSendError_ != nullptr &&
                *sharedSendError_ != 0)
            {
                return *sharedSendError_;
            }

            int sendError = 0;

            try
            {
                sendError =
                    MessageIO::sendMessage(
                        socket_,
                        result,
                        bytesSent,
                        sendTimeoutMs_
                    );
            }
            catch (...)
            {
                sendError =
                    ERROR_UNHANDLED_EXCEPTION;
            }

            // STEP 6: Invalidate the failed TCP stream
            // before releasing CS_SEND.
            if (sendError != 0)
            {
                if (sharedSendError_ != nullptr)
                {
                    *sharedSendError_ =
                        sendError;
                }

                if (shutdown(
                    socket_,
                    SD_BOTH
                ) == SOCKET_ERROR)
                {
                    const int error =
                        WSAGetLastError();

                    if (error != WSAENOTCONN)
                    {
                        workingStatistics_.shutdownError =
                            error;
                    }
                }

                return sendError;
            }
        }

        // STEP 7: Record successful transmission.
        ++workingStatistics_.sentResults;

        workingStatistics_.totalBytesSent +=
            static_cast<uint64_t>(
                bytesSent
                );

        publishStatistics();

        return 0;
}

// Executes the processing loop.
unsigned WorkerProcessingThread::run() noexcept
{
    try
    {
        MessageReceiver receiver;

        while (true)
        {
            // STEP 1: Check the stop event.
            const DWORD stopResult =
                WaitForSingleObject(
                    stopEvent_,
                    0
                );

            if (stopResult == WAIT_OBJECT_0)
            {
                break;
            }

            if (stopResult != WAIT_TIMEOUT)
            {
                workingStatistics_.lastError =
                    stopResult == WAIT_FAILED
                    ? static_cast<int>(
                        GetLastError()
                        )
                    : ERROR_INVALID_DATA;

                break;
            }

            // STEP 2: Stop after a shared transmission failure.
            const int sharedError =
                getSharedSendError();

            if (sharedError != 0)
            {
                workingStatistics_.lastError =
                    sharedError;

                break;
            }

            // STEP 3: Receive a complete message.
            int socketError = 0;

            const ReceiveStatus status =
                receiver.receive(
                    socket_,
                    socketError
                );

            int result = 0;

            switch (status)
            {
            case ReceiveStatus::MessageReady:

                result =
                    processMessage(receiver);

                break;

            case ReceiveStatus::WouldBlock:

                result =
                    waitForReadable();

                break;

            case ReceiveStatus::ConnectionClosed:

                workingStatistics_.peerClosed =
                    true;

                break;

            case ReceiveStatus::IncompleteMessage:
            case ReceiveStatus::InvalidMessage:

                result =
                    ERROR_INVALID_DATA;

                break;

            case ReceiveStatus::SocketError:

                result =
                    socketError != 0
                    ? socketError
                    : WSAECONNABORTED;

                break;

            default:

                result =
                    ERROR_INVALID_DATA;

                break;
            }

            // STEP 4: Stop on a terminal processing error.
            if (result != 0)
            {
                workingStatistics_.lastError =
                    result;

                break;
            }

            // STEP 5: Stop after peer disconnection.
            if (workingStatistics_.peerClosed)
            {
                break;
            }
        }
    }
    catch (...)
    {
        workingStatistics_.lastError =
            ERROR_UNHANDLED_EXCEPTION;
    }

    workingStatistics_.running =
        false;

    publishStatistics();

    return workingStatistics_.lastError == 0
        ? 0
        : 1;
}