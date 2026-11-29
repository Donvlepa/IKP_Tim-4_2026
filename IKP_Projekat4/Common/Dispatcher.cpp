
#include "pch.h"

#include "Dispatcher.h"
#include "Constants.h"

// Initializes the dispatcher with shared registries.
Dispatcher::Dispatcher(
    RequestRegistry& requests,
    WorkerRegistry& workers
) noexcept
    : requests_(requests),
    workers_(workers)
{
}

// Checks whether the original worker session is gone.
bool Dispatcher::isSessionGone(
    const WorkerReservation& reservation
) noexcept
{
    WorkerEntry worker;

    if (!workers_.getWorker(
        reservation.workerId,
        worker))
    {
        return false;
    }

    return worker.sessionId !=
        reservation.sessionId ||
        worker.status == WorkerStatus::DEAD;
}

// Releases a reservation or accepts a disconnected session.
int Dispatcher::releaseWorker(
    const WorkerReservation& reservation
) noexcept
{
    const int error =
        workers_.releaseReservation(
            reservation
        );

    if (error == WSAEINVAL &&
        workers_.getFatalError() == 0 &&
        isSessionGone(reservation))
    {
        return 0;
    }

    return error;
}

// Cancels reservations before an assignment has started.
DispatchResult Dispatcher::cancelPending(
    const RequestReservation& request,
    const WorkerReservation* worker,
    DispatchResult result
) noexcept
{
    // Restore the request semaphore signal.
    const int requestError =
        requests_.cancelReservation(
            request.lbRequestId
        );

    // Release the worker reservation if one exists.
    int workerError = 0;

    if (worker != nullptr)
    {
        workerError =
            releaseWorker(*worker);
    }

    // A failed rollback requires controlled shutdown.
    if (requestError != 0 ||
        workerError != 0)
    {
        result.status = DispatchStatus::Fatal;

        result.cleanupError =
            requestError != 0
            ? requestError
            : workerError;
    }

    return result;
}

// Executes one complete dispatcher cycle.
DispatchResult Dispatcher::dispatchOnce(
    uint32_t sendTimeoutMs
)
{
    DispatchResult result;

    // STEP 1: Validate configuration and registry health.
    if (sendTimeoutMs == 0)
    {
        result.status = DispatchStatus::Fatal;

        result.error = WSAEINVAL;

        return result;
    }

    const int requestError =
        requests_.getFatalError();

    const int workerError =
        workers_.getFatalError();

    if (requestError != 0 ||
        workerError != 0)
    {
        result.status = DispatchStatus::Fatal;

        result.error =
            requestError != 0
            ? requestError
            : workerError;

        return result;
    }

    if (!requests_.isValid() ||
        !workers_.isValid())
    {
        result.status = DispatchStatus::Fatal;

        result.error = WSAEINVAL;

        return result;
    }

    // STEP 2: Select and reserve the next request.
    RequestReservation request;

    int error =
        requests_.reserveNext(
            scheduler_,
            request,
            0
        );

    if (error != 0)
    {
        result.error = error;

        result.status =
            error == WSAEWOULDBLOCK
            ? DispatchStatus::Idle
            : DispatchStatus::Fatal;

        return result;
    }

    result.lbRequestId =
        request.lbRequestId;

    result.priority =
        request.priority;

    // STEP 3: Reserve an available worker.
    WorkerReservation worker;

    error =
        workers_.reserveFreeWorker(
            request.lbRequestId,
            worker,
            0
        );

    if (error != 0)
    {
        result.error = error;

        result.status =
            error == WSAEWOULDBLOCK
            ? DispatchStatus::Idle
            : DispatchStatus::Fatal;

        return cancelPending(
            request,
            nullptr,
            result
        );
    }

    result.workerId =
        worker.workerId;

    result.sessionId =
        worker.sessionId;

    // STEP 4: Acquire protected worker socket access.
    AssignmentSender sender;

    error =
        sender.acquire(
            workers_,
            worker
        );

    if (error != 0)
    {
        result.error = error;

        result.status =
            error == WSAEINVAL &&
            workers_.getFatalError() == 0 &&
            isSessionGone(worker)
            ? DispatchStatus::Retry
            : DispatchStatus::Fatal;

        return cancelPending(
            request,
            &worker,
            result
        );
    }

    // STEP 5: Copy application data into local memory.
    uint8_t data[
        Constants::MAX_REQUEST_DATA_SIZE
    ];

    uint32_t dataSize = 0;

    if (!requests_.copyRequestData(
        request.lbRequestId,
        data,
        sizeof(data),
        dataSize))
    {
        sender.release();

        result.status = DispatchStatus::Fatal;

        result.error = ERROR_INVALID_DATA;

        return cancelPending(
            request,
            &worker,
            result
        );
    }

    // STEP 6: Start the request assignment.
    // The worker session is protected during this operation.
    RequestAssignment assignment;

    error =
        requests_.startAssignment(
            request.lbRequestId,
            worker.workerId,
            assignment
        );

    if (error != 0)
    {
        sender.release();

        result.error = error;

        result.status =
            error == WSAEWOULDBLOCK
            ? DispatchStatus::Retry
            : DispatchStatus::Fatal;

        return cancelPending(
            request,
            &worker,
            result
        );
    }

    result.attemptId =
        assignment.attemptId;

    // STEP 7: Prepare the ASSIGN payload.
    AssignPayload payload;

    payload.lbRequestId =
        assignment.lbRequestId;

    payload.attemptId =
        assignment.attemptId;

    payload.priority =
        assignment.priority;

    payload.dataSize =
        dataSize;

    payload.data =
        dataSize > 0
        ? data
        : nullptr;

    // STEP 8: Send the complete ASSIGN message.
    const AssignmentSendResult sent =
        sender.send(
            payload,
            sendTimeoutMs
        );

    result.bytesSent =
        sent.bytesSent;

    result.error =
        sent.error;

    result.shutdownError =
        sent.shutdownError;

    // STEP 9: Commit successful scheduling.
    if (sent.error == 0)
    {
        const bool committed =
            scheduler_.commitAssignment(
                request.queuesBefore,
                assignment.priority,
                assignment.queuesAfter
            );

        sender.release();

        if (!committed)
        {
            // The message has already been sent.
            // Never requeue a successfully sent assignment
            // only because scheduler state is inconsistent.
            result.status = DispatchStatus::Fatal;

            result.error = ERROR_INVALID_DATA;

            return result;
        }

        result.status =
            DispatchStatus::Assigned;

        return result;
    }

    // STEP 10: Roll back a failed assignment.
    // Preserve the lease until request state is restored.
    const int requeueError =
        requests_.requeueAssignment(
            assignment.lbRequestId,
            assignment.workerId,
            assignment.attemptId
        );

    // Session operations require the lease to be released.
    sender.release();

    int recoveryError = 0;

    if (sent.transportFailed)
    {
        // Never return a failed TCP connection to the free queue.
        WorkerEntry previousState;

        const bool invalidated =
            workers_.markDead(
                worker.workerId,
                worker.sessionId,
                previousState
            );

        // TWR may have invalidated the session first.
        if (!invalidated &&
            !isSessionGone(worker))
        {
            recoveryError =
                ERROR_INVALID_DATA;
        }

        result.status =
            DispatchStatus::Retry;
    }
    else
    {
        // Local payload or API error without transport failure.
        recoveryError =
            releaseWorker(worker);

        result.status =
            DispatchStatus::Fatal;
    }

    // STEP 11: Check rollback and connection shutdown results.
    if (requeueError != 0 ||
        recoveryError != 0)
    {
        result.status =
            DispatchStatus::Fatal;

        result.cleanupError =
            requeueError != 0
            ? requeueError
            : recoveryError;
    }

    if (sent.shutdownError != 0)
    {
        result.status =
            DispatchStatus::Fatal;
    }

    return result;
}

// Returns the HIGH scheduling counter.
uint32_t Dispatcher::getHighCount()
const noexcept
{
    return scheduler_.getHighCount();
}

// Returns the MEDIUM scheduling counter.
uint32_t Dispatcher::getMediumCount()
const noexcept
{
    return scheduler_.getMediumCount();
}
