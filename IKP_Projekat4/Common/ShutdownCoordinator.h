#pragma once

#include "ShutdownDeadline.h"
#include "TurReceiver.h"
#include "TwrReceiver.h"
#include "DispatcherThread.h"
#include "ResponseThread.h"
#include "WorkerMonitorThread.h"

// Configures the graceful shutdown time limits.
struct ShutdownOptions
{
    uint32_t processingTimeoutMs =
        ShutdownDeadline::DEFAULT_DRAIN_TIMEOUT_MS;

    uint32_t responseTimeoutMs = 10000;
    uint32_t admissionTimeoutMs = 5000;
    uint32_t pollIntervalMs = 10;
};

// Contains the final shutdown outcome.
struct ShutdownReport
{
    bool admissionClosed = false;
    bool processingTimedOut = false;
    bool responseTimedOut = false;

    RequestCancellationResult cancellation;
    RequestDrainSnapshot finalSnapshot;

    int tdError = 0;
    int tmError = 0;
    int twrError = 0;
    int toError = 0;
    int turError = 0;

    int error = 0;

    uint64_t elapsedMs = 0;
};

// Coordinates graceful shutdown on the main LB thread.
// All borrowed components must remain alive throughout shutdown.
class ShutdownCoordinator
{
public:
    ShutdownCoordinator(
        ShutdownState& state,
        RequestRegistry& requests,
        WorkerRegistry& workers,
        ConnectionHandoff& handoff,
        TurReceiver& tur,
        TwrReceiver& twr,
        DispatcherThread& td,
        ResponseThread& to,
        WorkerMonitorThread& tm
    ) noexcept;

    ShutdownCoordinator(const ShutdownCoordinator&) = delete;
    ShutdownCoordinator& operator=(const ShutdownCoordinator&) = delete;

    // Requires all functional threads to have been started.
    // Must be called exactly once by the lifecycle owner.
    int shutdown(
        ShutdownReport& report,
        const ShutdownOptions& options = ShutdownOptions{}
    ) noexcept;

private:
    ShutdownState& state_;
    RequestRegistry& requests_;
    WorkerRegistry& workers_;
    ConnectionHandoff& handoff_;

    TurReceiver& tur_;
    TwrReceiver& twr_;
    DispatcherThread& td_;
    ResponseThread& to_;
    WorkerMonitorThread& tm_;

    int checkProcessingHealth() noexcept;
    int checkOutputHealth() noexcept;

    int waitForAdmissionClosure(
        const ShutdownOptions& options
    ) noexcept;

    int waitForProcessing(
        ShutdownReport& report,
        const ShutdownOptions& options
    ) noexcept;

    int waitForResponses(
        ShutdownReport& report,
        const ShutdownOptions& options
    ) noexcept;

    static bool validOptions(
        const ShutdownOptions& options
    ) noexcept;

    static void recordError(
        ShutdownReport& report,
        int error
    ) noexcept;
};