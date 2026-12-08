#include "pch.h"

#include "TwrReceiver.h"

// Validates and completes a worker RESULT message.
int TwrReceiver::handleResult(
    WorkerSlot& worker,
    const ResultPayload& result
) noexcept
{
    ConnectionContext* connection =
        worker.connection;

    if (connection == nullptr)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 1: Record the observed RESULT.
    worker.information.lastLbRequestId =
        result.lbRequestId;

    worker.information.lastAttemptId =
        result.attemptId;

    ++worker.information.observedResults;

    ++workingStatistics_.observedResults;

    // Preserve previous diagnostic modes.
    if (requestRegistry_ == nullptr)
    {
        return 0;
    }

    if (workerRegistry_ == nullptr)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 2: Validate result identifiers.
    if (result.lbRequestId == 0 ||
        result.attemptId == 0)
    {
        ++workingStatistics_.rejectedResults;

        return 0;
    }

    // STEP 3: Check registry health.
    const int workerError =
        workerRegistry_->getFatalError();

    if (workerError != 0)
    {
        return workerError;
    }

    const int requestError =
        requestRegistry_->getFatalError();

    if (requestError != 0)
    {
        return requestError;
    }

    // STEP 4: Retrieve the current worker state.
    WorkerEntry current;

    if (!workerRegistry_->getWorker(
        connection->workerId,
        current))
    {
        ++workingStatistics_.rejectedResults;

        return 0;
    }

    // Reject messages from old sessions, free workers
    // and workers assigned to another request.
    if (current.sessionId !=
        connection->sessionId ||

        current.workerSocket !=
        connection->getSocket() ||

        current.status !=
        WorkerStatus::BUSY ||

        current.currentRequestId !=
        result.lbRequestId ||

        current.currentReservationId == 0)
    {
        ++workingStatistics_.rejectedResults;

        return 0;
    }

    // STEP 5: Capture the exact reservation identity.
    WorkerReservation reservation;

    reservation.workerId =
        current.workerId;

    reservation.sessionId =
        current.sessionId;

    reservation.requestId =
        current.currentRequestId;

    reservation.reservationId =
        current.currentReservationId;

    // STEP 6: Protect the worker session.
    // Waits for an ongoing ASSIGN send to finish.
    WorkerSendLease lease;

    const int leaseError =
        workerRegistry_->acquireSendLease(
            reservation,
            lease
        );

    if (leaseError != 0)
    {
        const int fatalError =
            workerRegistry_->getFatalError();

        if (fatalError != 0)
        {
            return fatalError;
        }

        if (leaseError == WSAEINVAL)
        {
            ++workingStatistics_.rejectedResults;

            return 0;
        }

        return leaseError;
    }

    // Verify that the protected socket is still the
    // socket from which this RESULT was received.
    if (lease.getSocket() !=
        connection->getSocket())
    {
        ++workingStatistics_.rejectedResults;

        return 0;
    }

    // STEP 7: Atomically validate and store the result.
    const int completionError =
        requestRegistry_->completeAssignment(
            reservation.workerId,
            result
        );

    if (completionError != 0)
    {
        lease.release();

        const int fatalError =
            requestRegistry_->getFatalError();

        if (fatalError != 0)
        {
            return fatalError;
        }

        if (completionError == WSAEINVAL)
        {
            // Duplicate, stale or mismatched RESULT.
            ++workingStatistics_.rejectedResults;

            return 0;
        }

        // Allocation or internal failure.
        return completionError;
    }

    ++workingStatistics_.acceptedResults;

    // STEP 8: Release the session lease.
    //
    // releaseReservation() acquires the same SRW lock,
    // therefore the lease must be released first.
    lease.release();

    // STEP 9: Return the worker to the free queue.
    const int releaseError =
        workerRegistry_->releaseReservation(
            reservation
        );

    if (releaseError == 0)
    {
        ++workingStatistics_.releasedWorkers;

        return 0;
    }

    const int fatalError =
        workerRegistry_->getFatalError();

    if (fatalError != 0)
    {
        return fatalError;
    }

    // The worker may have disconnected after the
    // result was committed but before its release.
    //
    // The completed result remains valid.
    if (releaseError == WSAEINVAL)
    {
        WorkerEntry latest;

        if (workerRegistry_->getWorker(
            reservation.workerId,
            latest))
        {
            if (latest.sessionId !=
                reservation.sessionId ||

                latest.status ==
                WorkerStatus::DEAD)
            {
                return 0;
            }
        }
    }

    // Unexpected release failure is an internal error.
    return releaseError;
}