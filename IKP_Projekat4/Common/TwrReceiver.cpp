#include "pch.h"

#include <winsock2.h>
#include <Windows.h>
#include <process.h>
#include <exception>

#include "TwrReceiver.h"
#include "PayloadCodec.h"

#pragma comment(lib, "Ws2_32.lib")

namespace
{
    constexpr uint32_t SELECT_TIMEOUT_MS = 50;

    constexpr int MAX_HANDOFFS_PER_POLL = 16;

    constexpr int MAX_MESSAGES_PER_POLL = 16;
}

// Initializes TWR in diagnostic mode.
TwrReceiver::TwrReceiver(
    ConnectionHandoff& handoff
) noexcept
    : handoff_(handoff),
    workerRegistry_(nullptr),
    requestRegistry_(nullptr),
    workers_{},
    nextSessionId_(1),
    stopEvent_(nullptr),
    thread_(nullptr),
    workingStatistics_{},
    publishedStatistics_{},
    publishedWorkers_{}
{
    InitializeCriticalSection(&statisticsLock_);
}

// Initializes TWR with a shared worker registry.
TwrReceiver::TwrReceiver(
    ConnectionHandoff& handoff,
    WorkerRegistry& workerRegistry
) noexcept
    : TwrReceiver(handoff)
{
    workerRegistry_ = &workerRegistry;
}

// Initializes production RESULT processing and recovery.
TwrReceiver::TwrReceiver(
    ConnectionHandoff& handoff,
    WorkerRegistry& workerRegistry,
    RequestRegistry& requestRegistry
) noexcept
    : TwrReceiver(handoff, workerRegistry)
{
    requestRegistry_ = &requestRegistry;
}

// Stops TWR before releasing shared resources.
TwrReceiver::~TwrReceiver() noexcept
{
    stop();

    if (thread_ != nullptr ||
        stopEvent_ != nullptr)
    {
        std::terminate();
    }

    DeleteCriticalSection(&statisticsLock_);
}

// Starts the receiver thread.
int TwrReceiver::start()
{
    if (thread_ != nullptr ||
        stopEvent_ != nullptr ||
        handoff_.isSealed())
    {
        return WSAEINVAL;
    }

    if (workerRegistry_ != nullptr &&
        !workerRegistry_->isValid())
    {
        const int error =
            workerRegistry_->getFatalError();

        return error != 0
            ? error
            : WSAEINVAL;
    }

    if (requestRegistry_ != nullptr &&
        !requestRegistry_->isValid())
    {
        const int error =
            requestRegistry_->getFatalError();

        return error != 0
            ? error
            : WSAEINVAL;
    }

    workingStatistics_ = TwrStatistics{};

    publishStatistics();

    stopEvent_ = CreateEventW(
        nullptr,
        TRUE,
        FALSE,
        nullptr
    );

    if (stopEvent_ == nullptr)
    {
        return static_cast<int>(GetLastError());
    }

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
        if (!CloseHandle(stopEvent_))
        {
            return static_cast<int>(GetLastError());
        }

        stopEvent_ = nullptr;

        return WSAENOBUFS;
    }

    thread_ =
        reinterpret_cast<HANDLE>(threadHandle);

    return 0;
}

// Signals shutdown and joins TWR.
int TwrReceiver::stop() noexcept
{
    if (thread_ != nullptr)
    {
        if (!SetEvent(stopEvent_))
        {
            return static_cast<int>(GetLastError());
        }

        const DWORD waitResult =
            WaitForSingleObject(
                thread_,
                INFINITE
            );

        if (waitResult != WAIT_OBJECT_0)
        {
            return waitResult == WAIT_FAILED
                ? static_cast<int>(GetLastError())
                : WSAEINVAL;
        }

        if (!CloseHandle(thread_))
        {
            return static_cast<int>(GetLastError());
        }

        thread_ = nullptr;
    }

    if (stopEvent_ != nullptr)
    {
        if (!CloseHandle(stopEvent_))
        {
            return static_cast<int>(GetLastError());
        }

        stopEvent_ = nullptr;
    }

    int result = getStatistics().lastError;

    // Release connections that were never adopted.
    if (handoff_.isSealed())
    {
        ConnectionContext* connection = nullptr;

        while ((connection = handoff_.tryPop()) != nullptr)
        {
            const int cleanupResult =
                connection->close();

            if (result == 0 &&
                cleanupResult != 0)
            {
                result = cleanupResult;
            }

            delete connection;
        }
    }

    if (result == 0 &&
        workerRegistry_ != nullptr)
    {
        result =
            workerRegistry_->getFatalError();
    }

    if (result == 0 &&
        requestRegistry_ != nullptr)
    {
        result =
            requestRegistry_->getFatalError();
    }

    return result;
}

// Returns synchronized statistics.
TwrStatistics TwrReceiver::getStatistics() noexcept
{
    EnterCriticalSection(&statisticsLock_);

    const TwrStatistics result =
        publishedStatistics_;

    LeaveCriticalSection(&statisticsLock_);

    return result;
}

// Returns synchronized worker diagnostics.
bool TwrReceiver::getWorker(
    uint64_t workerId,
    TwrWorkerInfo& information
) noexcept
{
    if (workerId == 0)
    {
        return false;
    }

    EnterCriticalSection(&statisticsLock_);

    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        if (publishedWorkers_[i].workerId == workerId)
        {
            information = publishedWorkers_[i];

            LeaveCriticalSection(&statisticsLock_);

            return true;
        }
    }

    LeaveCriticalSection(&statisticsLock_);

    return false;
}

// Publishes a consistent diagnostic snapshot.
void TwrReceiver::publishStatistics() noexcept
{
    EnterCriticalSection(&statisticsLock_);

    publishedStatistics_ = workingStatistics_;

    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        publishedWorkers_[i] =
            workers_[i].information;
    }

    LeaveCriticalSection(&statisticsLock_);
}

// Checks the shutdown event.
bool TwrReceiver::shutdownRequested() const noexcept
{
    return WaitForSingleObject(
        stopEvent_,
        0
    ) == WAIT_OBJECT_0;
}

// Windows thread entry point.
unsigned __stdcall TwrReceiver::threadEntry(
    void* parameter
)
{
    TwrReceiver* receiver =
        static_cast<TwrReceiver*>(parameter);

    return receiver->run();
}

// Executes the TWR event loop.
unsigned TwrReceiver::run()
{
    try
    {
        while (!shutdownRequested())
        {
            const int result = pollOnce();

            if (result != 0 &&
                workingStatistics_.lastError == 0)
            {
                workingStatistics_.lastError = result;
            }

            publishStatistics();

            if (workingStatistics_.lastError != 0)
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

    // TWR remains the sole owner of worker sockets.
    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        closeWorker(i, false);
    }

    publishStatistics();

    return workingStatistics_.lastError == 0
        ? 0
        : 1;
}

// Processes one TWR polling iteration.
int TwrReceiver::pollOnce()
{
    if (shutdownRequested())
    {
        return 0;
    }

    // STEP 1: Check registry health.
    if (workerRegistry_ != nullptr)
    {
        const int error =
            workerRegistry_->getFatalError();

        if (error != 0)
        {
            return error;
        }
    }

    if (requestRegistry_ != nullptr)
    {
        const int error =
            requestRegistry_->getFatalError();

        if (error != 0)
        {
            return error;
        }
    }

    // Checks the exact worker connection session.
    const auto isSessionActive =
        [this](const ConnectionContext& connection)
        {
            if (workerRegistry_ == nullptr)
            {
                return true;
            }

            WorkerEntry worker;

            if (!workerRegistry_->getWorker(
                connection.workerId,
                worker))
            {
                return false;
            }

            return
                worker.sessionId ==
                connection.sessionId &&

                worker.status !=
                WorkerStatus::DEAD &&

                worker.workerSocket ==
                connection.getSocket();
        };

    // STEP 2: Close sessions invalidated by TM or TD.
    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        if (shutdownRequested())
        {
            return 0;
        }

        ConnectionContext* connection =
            workers_[i].connection;

        if (connection != nullptr &&
            !isSessionActive(*connection))
        {
            closeWorker(i, false);
        }

        if (workingStatistics_.lastError != 0)
        {
            return workingStatistics_.lastError;
        }
    }

    // STEP 3: Adopt new worker connections.
    adoptConnections();

    if (workingStatistics_.lastError != 0)
    {
        return workingStatistics_.lastError;
    }

    if (workerRegistry_ != nullptr)
    {
        const int error =
            workerRegistry_->getFatalError();

        if (error != 0)
        {
            return error;
        }
    }

    if (shutdownRequested())
    {
        return 0;
    }

    // STEP 4: Prepare the socket readiness set.
    fd_set readSet;

    FD_ZERO(&readSet);

    bool hasBufferedWork = false;

    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        ConnectionContext* connection =
            workers_[i].connection;

        if (connection == nullptr)
        {
            continue;
        }

        FD_SET(
            connection->getSocket(),
            &readSet
        );

        if (connection->needsDrain)
        {
            hasBufferedWork = true;
        }
    }

    // Winsock select requires at least one socket.
    if (readSet.fd_count == 0)
    {
        const DWORD result =
            WaitForSingleObject(
                stopEvent_,
                SELECT_TIMEOUT_MS
            );

        if (result == WAIT_FAILED)
        {
            return static_cast<int>(GetLastError());
        }

        return 0;
    }

    const uint32_t timeoutMs =
        hasBufferedWork || !handoff_.isEmpty()
        ? 0
        : SELECT_TIMEOUT_MS;

    timeval timeout = {};

    timeout.tv_sec =
        static_cast<long>(timeoutMs / 1000);

    timeout.tv_usec =
        static_cast<long>(
            (timeoutMs % 1000) * 1000
            );

    // STEP 5: Wait for incoming worker messages.
    const int selected =
        select(
            0,
            &readSet,
            nullptr,
            nullptr,
            &timeout
        );

    if (selected == SOCKET_ERROR)
    {
        return WSAGetLastError();
    }

    if (shutdownRequested())
    {
        return 0;
    }

    // STEP 6: Process ready and buffered connections.
    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        if (shutdownRequested())
        {
            return 0;
        }

        ConnectionContext* connection =
            workers_[i].connection;

        if (connection == nullptr)
        {
            continue;
        }

        // A session may expire while select is waiting.
        if (!isSessionActive(*connection))
        {
            closeWorker(i, false);
        }
        else
        {
            const bool socketReady =
                selected > 0 &&

                FD_ISSET(
                    connection->getSocket(),
                    &readSet
                );

            if (socketReady ||
                connection->needsDrain)
            {
                processWorker(i);
            }
        }

        if (workingStatistics_.lastError != 0)
        {
            return workingStatistics_.lastError;
        }
    }

    return 0;
}

// Registers a worker and assigns a session ID.
int TwrReceiver::registerWorkerConnection(
    ConnectionContext& connection,
    uint64_t heartbeatTimeMs
)
{
    if (workerRegistry_ != nullptr)
    {
        // STEP 1: Reclaim stale queue capacity before
        // production worker registration.
        //
        // Standalone diagnostic modes retain their
        // original queue behavior.
        if (requestRegistry_ != nullptr)
        {
            std::size_t removed = 0;

            const int cleanupError =
                workerRegistry_->purgeStaleFreeWorkers(
                    removed
                );

            if (cleanupError != 0)
            {
                return cleanupError;
            }
        }

        // STEP 2: Register the new worker session.
        uint64_t sessionId = 0;

        const int result =
            workerRegistry_->registerWorker(
                connection.workerId,
                connection.getSocket(),
                heartbeatTimeMs,
                sessionId
            );

        connection.sessionId = sessionId;

        return result;
    }

    if (workerExists(connection.workerId))
    {
        return WSAEALREADY;
    }

    if (nextSessionId_ == 0)
    {
        return WSAENOBUFS;
    }

    connection.sessionId = nextSessionId_++;

    return 0;
}

// Takes ownership of worker connections from TUR.
void TwrReceiver::adoptConnections()
{
    for (int i = 0; i < MAX_HANDOFFS_PER_POLL; ++i)
    {
        if (shutdownRequested())
        {
            return;
        }

        ConnectionContext* connection =
            handoff_.tryPop();

        if (connection == nullptr)
        {
            return;
        }

        if (!connection->hasSocket() ||

            connection->role !=
            ConnectionRole::Worker ||

            connection->workerId == 0 ||

            connection->sessionId != 0)
        {
            connection->sessionId = 0;

            rejectConnection(connection);

            continue;
        }

        const std::size_t slot = findFreeSlot();

        if (slot == MAX_WORKERS)
        {
            rejectConnection(connection);

            continue;
        }

        const uint64_t heartbeatTimeMs =
            GetTickCount64();

        int result = 0;

        try
        {
            result =
                registerWorkerConnection(
                    *connection,
                    heartbeatTimeMs
                );
        }
        catch (...)
        {
            workingStatistics_.lastError =
                ERROR_UNHANDLED_EXCEPTION;

            rejectConnection(connection);

            return;
        }

        if (result != 0)
        {
            if (workerRegistry_ != nullptr)
            {
                const int error =
                    workerRegistry_->getFatalError();

                if (error != 0)
                {
                    workingStatistics_.lastError =
                        error;
                }
            }

            rejectConnection(connection);

            if (workingStatistics_.lastError != 0)
            {
                return;
            }

            continue;
        }

        connection->needsDrain = true;

        WorkerSlot& worker = workers_[slot];

        worker.connection = connection;

        worker.information = TwrWorkerInfo{};

        worker.information.workerId =
            connection->workerId;

        worker.information.sessionId =
            connection->sessionId;

        worker.information.lastHeartbeatAt =
            heartbeatTimeMs;

        ++workingStatistics_.activeWorkers;

        ++workingStatistics_.registeredWorkers;
    }
}

// Updates the heartbeat of an active worker session.
bool TwrReceiver::handleHeartbeat(
    WorkerSlot& worker
) noexcept
{
    ConnectionContext* connection =
        worker.connection;

    if (connection == nullptr)
    {
        return false;
    }

    const uint64_t heartbeatTimeMs =
        GetTickCount64();

    if (workerRegistry_ != nullptr)
    {
        if (!workerRegistry_->updateHeartbeat(
            connection->workerId,
            connection->sessionId,
            heartbeatTimeMs))
        {
            return false;
        }
    }

    worker.information.lastHeartbeatAt =
        heartbeatTimeMs;

    ++worker.information.observedHeartbeats;

    ++workingStatistics_.observedHeartbeats;

    return true;
}

// Receives messages from one worker connection.
void TwrReceiver::processWorker(
    std::size_t index
)
{
    WorkerSlot& worker = workers_[index];

    ConnectionContext* connection =
        worker.connection;

    if (connection == nullptr)
    {
        return;
    }

    connection->needsDrain = false;

    for (int i = 0; i < MAX_MESSAGES_PER_POLL; ++i)
    {
        if (shutdownRequested())
        {
            return;
        }

        int socketError = 0;

        const ReceiveStatus status =
            connection->receiver.receive(
                connection->getSocket(),
                socketError
            );

        if (status == ReceiveStatus::WouldBlock)
        {
            return;
        }

        if (status == ReceiveStatus::ConnectionClosed ||
            status == ReceiveStatus::SocketError)
        {
            closeWorker(index, false);

            return;
        }

        if (status != ReceiveStatus::MessageReady)
        {
            closeWorker(index, true);

            return;
        }

        MessageHeader header = {};

        const uint8_t* payload = nullptr;

        if (!connection->receiver.getMessage(
            header,
            payload))
        {
            closeWorker(index, true);

            return;
        }

        // STEP 1: Handle HEARTBEAT.
        if (header.type == MessageType::HEARTBEAT)
        {
            HeartbeatPayload heartbeat;

            if (!PayloadCodec::deserializeHeartbeat(
                payload,
                header.length,
                heartbeat))
            {
                closeWorker(index, true);

                return;
            }

            if (!handleHeartbeat(worker))
            {
                closeWorker(index, false);

                return;
            }
        }
        // STEP 2: Handle RESULT.
        else if (header.type == MessageType::RESULT)
        {
            ResultPayload result;

            if (!PayloadCodec::deserializeResult(
                payload,
                header.length,
                result))
            {
                closeWorker(index, true);

                return;
            }

            const int resultError =
                handleResult(worker, result);

            if (resultError != 0)
            {
                workingStatistics_.lastError =
                    resultError;

                return;
            }
        }
        else
        {
            closeWorker(index, true);

            return;
        }

        // Consume both accepted and stale messages.
        if (!connection->receiver.consumeMessage())
        {
            closeWorker(index, true);

            return;
        }
    }

    connection->needsDrain = true;
}

// Invalidates the original connection session.
//
// In production mode, any unfinished assignment is
// recovered before the socket is closed.
void TwrReceiver::invalidateConnection(
    ConnectionContext& connection
) noexcept
{
    if (workerRegistry_ == nullptr ||
        connection.sessionId == 0)
    {
        return;
    }

    // Preserve standalone registry diagnostic behavior.
    if (requestRegistry_ == nullptr)
    {
        WorkerEntry previousState;

        workerRegistry_->markDead(
            connection.workerId,
            connection.sessionId,
            previousState
        );

        return;
    }

    // Recover the exact disconnected worker session.
    WorkerFailureResult recovery;

    const int recoveryError =
        workerRegistry_->recoverDisconnectedWorker(
            *requestRegistry_,
            connection.workerId,
            connection.sessionId,
            recovery
        );

    if (recovery.requestRequeued)
    {
        ++workingStatistics_.recoveredRequests;
    }

    if (recoveryError != 0)
    {
        // Preserve the first fatal error.
        if (workingStatistics_.lastError == 0)
        {
            workingStatistics_.lastError =
                recoveryError;
        }

        // Ensure best-effort session invalidation during
        // fatal cleanup before closing the owned socket.
        if (!recovery.invalidated)
        {
            WorkerEntry previousState;

            workerRegistry_->markDead(
                connection.workerId,
                connection.sessionId,
                previousState
            );
        }
    }

    // If TM or TD already invalidated this session,
    // the recovery operation is a harmless no-op.
}

// Releases an active worker connection.
void TwrReceiver::closeWorker(
    std::size_t index,
    bool rejected
) noexcept
{
    WorkerSlot& worker = workers_[index];

    ConnectionContext* connection =
        worker.connection;

    if (connection == nullptr)
    {
        return;
    }

    // STEP 1: Invalidate the session and recover its request.
    invalidateConnection(*connection);

    // STEP 2: Close only the socket owned by TWR.
    const int result = connection->close();

    if (result != 0 &&
        workingStatistics_.lastError == 0)
    {
        workingStatistics_.lastError = result;
    }

    delete connection;

    // STEP 3: Clear the local connection slot.
    worker.connection = nullptr;

    worker.information = TwrWorkerInfo{};

    --workingStatistics_.activeWorkers;

    ++workingStatistics_.disconnectedWorkers;

    if (rejected)
    {
        ++workingStatistics_.rejectedWorkers;
    }
}

// Releases a rejected worker connection.
void TwrReceiver::rejectConnection(
    ConnectionContext* connection
) noexcept
{
    if (connection == nullptr)
    {
        return;
    }

    ++workingStatistics_.rejectedWorkers;

    invalidateConnection(*connection);

    const int result = connection->close();

    if (result != 0 &&
        workingStatistics_.lastError == 0)
    {
        workingStatistics_.lastError = result;
    }

    delete connection;
}

// Finds an unused worker connection slot.
std::size_t TwrReceiver::findFreeSlot() const noexcept
{
    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        if (workers_[i].connection == nullptr)
        {
            return i;
        }
    }

    return MAX_WORKERS;
}

// Checks for duplicate workers in diagnostic mode.
bool TwrReceiver::workerExists(
    uint64_t workerId
) const noexcept
{
    for (std::size_t i = 0; i < MAX_WORKERS; ++i)
    {
        if (workers_[i].connection != nullptr &&

            workers_[i].information.workerId ==
            workerId)
        {
            return true;
        }
    }

    return false;
}