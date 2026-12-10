#include "pch.h"

#include "ShutdownCoordinator.h"

// Initializes the shared shutdown coordinator.
ShutdownCoordinator::ShutdownCoordinator(
    ShutdownState& state,
    RequestRegistry& requests,
    WorkerRegistry& workers,
    ConnectionHandoff& handoff,
    TurReceiver& tur,
    TwrReceiver& twr,
    DispatcherThread& td,
    ResponseThread& to,
    WorkerMonitorThread& tm
) noexcept
    : state_(state),
    requests_(requests),
    workers_(workers),
    handoff_(handoff),
    tur_(tur),
    twr_(twr),
    td_(td),
    to_(to),
    tm_(tm)
{
}

// Preserves the first reported shutdown failure.
void ShutdownCoordinator::recordError(
    ShutdownReport& report,
    int error
) noexcept
{
    if (report.error == 0 && error != 0)
    {
        report.error = error;
    }
}

// Validates all configured time limits.
bool ShutdownCoordinator::validOptions(
    const ShutdownOptions& options
) noexcept
{
    return
        options.processingTimeoutMs > 0 &&
        options.processingTimeoutMs != INFINITE &&
        options.responseTimeoutMs > 0 &&
        options.responseTimeoutMs != INFINITE &&
        options.admissionTimeoutMs > 0 &&
        options.admissionTimeoutMs != INFINITE &&
        options.pollIntervalMs > 0 &&
        options.pollIntervalMs != INFINITE &&
        options.pollIntervalMs <= options.processingTimeoutMs &&
        options.pollIntervalMs <= options.responseTimeoutMs &&
        options.pollIntervalMs <= options.admissionTimeoutMs;
}

// Checks the components required for response delivery.
int ShutdownCoordinator::checkOutputHealth() noexcept
{
    const int requestError = requests_.getFatalError();

    if (requestError != 0)
    {
        return requestError;
    }

    const TurStatistics tur = tur_.getStatistics();

    if (tur.lastError != 0)
    {
        return tur.lastError;
    }

    const ResponseThreadStatistics output = to_.getStatistics();

    if (output.lastError != 0)
    {
        return output.lastError;
    }

    return output.running ? 0 : ERROR_INVALID_DATA;
}

// Checks all functional components during processing.
int ShutdownCoordinator::checkProcessingHealth() noexcept
{
    const int outputError = checkOutputHealth();

    if (outputError != 0)
    {
        return outputError;
    }

    const int workerError = workers_.getFatalError();

    if (workerError != 0)
    {
        return workerError;
    }

    const TwrStatistics twr = twr_.getStatistics();

    if (twr.lastError != 0)
    {
        return twr.lastError;
    }

    const DispatcherStatistics td = td_.getStatistics();

    if (td.lastError != 0 || !td.running)
    {
        return td.lastError != 0
            ? td.lastError
            : ERROR_INVALID_DATA;
    }

    const WorkerMonitorStatistics tm = tm_.getStatistics();

    if (tm.lastError != 0 || !tm.running)
    {
        return tm.lastError != 0
            ? tm.lastError
            : ERROR_INVALID_DATA;
    }

    return 0;
}

// Waits for TUR to acknowledge the admission shutdown.
int ShutdownCoordinator::waitForAdmissionClosure(
    const ShutdownOptions& options
) noexcept
{
    const uint64_t started = GetTickCount64();

    while (true)
    {
        const TurStatistics statistics = tur_.getStatistics();

        if (statistics.lastError != 0)
        {
            return statistics.lastError;
        }

        if (statistics.draining &&
            !statistics.acceptingConnections &&
            statistics.listeningPort == 0 &&
            statistics.pendingConnections == 0 &&
            handoff_.isSealed())
        {
            return 0;
        }

        const int healthError = checkProcessingHealth();

        if (healthError != 0)
        {
            return healthError;
        }

        const uint64_t elapsed = GetTickCount64() - started;

        if (elapsed >= options.admissionTimeoutMs)
        {
            return WSAETIMEDOUT;
        }

        Sleep(options.pollIntervalMs);
    }
}

// Allows accepted processing work to finish before its deadline.
int ShutdownCoordinator::waitForProcessing(
    ShutdownReport& report,
    const ShutdownOptions& options
) noexcept
{
    while (true)
    {
        const int healthError = checkProcessingHealth();

        if (healthError != 0)
        {
            return healthError;
        }

        RequestDrainSnapshot snapshot;

        const int snapshotError = requests_.getDrainSnapshot(snapshot);

        if (snapshotError != 0)
        {
            return snapshotError;
        }

        const ShutdownSnapshot shutdownState = state_.getSnapshot();

        const DrainDecision decision = ShutdownDeadline::evaluate(
            shutdownState,
            snapshot,
            GetTickCount64(),
            options.processingTimeoutMs
        );

        switch (decision)
        {
        case DrainDecision::ProcessingComplete:
            return 0;

        case DrainDecision::TimeoutReached:
            report.processingTimedOut = true;

            return state_.beginCancellation();

        case DrainDecision::Wait:
            break;

        default:
            return ERROR_INVALID_DATA;
        }

        Sleep(options.pollIntervalMs);
    }
}

// Waits for all queued and active response deliveries.
int ShutdownCoordinator::waitForResponses(
    ShutdownReport& report,
    const ShutdownOptions& options
) noexcept
{
    const uint64_t started = GetTickCount64();

    while (true)
    {
        const int healthError = checkOutputHealth();

        if (healthError != 0)
        {
            return healthError;
        }

        RequestDrainSnapshot snapshot;

        const int snapshotError = requests_.getDrainSnapshot(snapshot);

        if (snapshotError != 0)
        {
            return snapshotError;
        }

        if (!snapshot.isProcessingComplete())
        {
            return ERROR_INVALID_DATA;
        }

        if (snapshot.isDrained())
        {
            return 0;
        }

        const uint64_t elapsed = GetTickCount64() - started;

        if (elapsed >= options.responseTimeoutMs)
        {
            report.responseTimedOut = true;

            return WSAETIMEDOUT;
        }

        Sleep(options.pollIntervalMs);
    }
}

// Executes the complete graceful shutdown sequence.
int ShutdownCoordinator::shutdown(
    ShutdownReport& report,
    const ShutdownOptions& options
) noexcept
{
    report = ShutdownReport{};

    const uint64_t started = GetTickCount64();

    if (!validOptions(options) ||
        !state_.isValid() ||
        state_.getSnapshot().phase != ShutdownPhase::RUNNING)
    {
        report.error = WSAEINVAL;

        return report.error;
    }

    // STEP 1: Atomically disable new request admission.
    const int drainError = state_.requestDrain();

    recordError(report, drainError);

    if (report.error == 0)
    {
        const int admissionError = waitForAdmissionClosure(options);

        recordError(report, admissionError);

        report.admissionClosed = admissionError == 0;
    }

    // STEP 2: Keep processing and output threads active.
    if (report.error == 0)
    {
        recordError(
            report,
            waitForProcessing(report, options)
        );
    }

    // STEP 3: Stop dispatching new assignments.
    // stop() joins the thread and completes its current cycle.
    report.tdError = td_.stop();

    recordError(report, report.tdError);

    // STEP 4: Stop automatic timeout recovery.
    report.tmError = tm_.stop();

    recordError(report, report.tmError);

    // Prevent any further connection transfers.
    handoff_.seal();

    // STEP 5: Join TWR and close worker connections.
    // Existing worker recovery may requeue BUSY requests.
    report.twrError = twr_.stop();

    recordError(report, report.twrError);

    // STEP 6: Cancel unfinished work after all processing
    // and recovery operations have stopped.
    if (report.error == 0 && report.processingTimedOut)
    {
        recordError(
            report,
            requests_.cancelUnfinishedRequests(
                report.cancellation)
        );
    }

    // STEP 7: Deliver all SUCCESS and CANCELLED responses.
    // TUR and TO must remain active until delivery finishes.
    if (report.error == 0)
    {
        recordError(
            report,
            waitForResponses(report, options)
        );
    }

    // STEP 8: Enter final stopping.
    if (drainError == 0)
    {
        recordError(report, state_.beginStopping());
    }

    // STEP 9: Join TO before closing user connections.
    report.toError = to_.stop();

    recordError(report, report.toError);

    report.turError = tur_.stop();

    recordError(report, report.turError);

    // STEP 10: Verify the final request and connection state.
    recordError(
        report,
        requests_.getDrainSnapshot(report.finalSnapshot)
    );

    if (!report.finalSnapshot.isDrained() ||
        !handoff_.isEmpty() ||
        workers_.getActiveWorkerCount() != 0 ||
        workers_.getFreeWorkerCount() != 0 ||
        tur_.getStatistics().activeUsers != 0 ||
        tur_.getStatistics().pendingConnections != 0 ||
        twr_.getStatistics().activeWorkers != 0)
    {
        recordError(report, ERROR_INVALID_DATA);
    }

    // Mark STOPPED only after successful finalization.
    if (report.error == 0)
    {
        recordError(report, state_.markStopped());
    }

    report.elapsedMs = GetTickCount64() - started;

    return report.error;
}