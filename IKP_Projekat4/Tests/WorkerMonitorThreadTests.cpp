#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>

#include "WorkerMonitorThread.h"
#include "WorkerRegistry.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr uint32_t SCAN_INTERVAL_MS = 20;

    constexpr uint32_t HEARTBEAT_TIMEOUT_MS = 100;

    void check(
        bool condition,
        const char* message)
    {
        if (!condition)
        {
            std::cerr
                << "[FAIL] "
                << message << "\n";

            std::abort();
        }
    }

    void checkResult(
        int result,
        const char* message)
    {
        if (result != 0)
        {
            std::cerr
                << "[FAIL] "
                << message
                << " | Error: "
                << result << "\n";

            std::abort();
        }
    }

    template<typename Predicate>
    void waitUntil(
        Predicate predicate,
        const char* message)
    {
        const uint64_t started =
            GetTickCount64();

        while (!predicate())
        {
            check(
                GetTickCount64() - started <
                TEST_TIMEOUT_MS,
                message
            );

            Sleep(1);
        }
    }

    struct TimeoutContext
    {
        WorkerRegistry* registry = nullptr;

        WorkerEntry expiredStates[4];

        std::size_t expiredCount = 0;

        uint64_t refreshedWorkerId = 0;

        int injectedError = 0;
    };

    int handleTimeout(
        void* parameter,
        const WorkerHeartbeatTimeout& candidate,
        uint64_t nowMs,
        uint32_t timeoutMs,
        bool& expired
    ) noexcept
    {
        expired = false;

        if (parameter == nullptr)
        {
            return WSAEINVAL;
        }

        TimeoutContext* context =
            static_cast<TimeoutContext*>(
                parameter
                );

        if (context->registry == nullptr)
        {
            return WSAEINVAL;
        }

        if (context->injectedError != 0)
        {
            return context->injectedError;
        }

        // Simulate a refreshed heartbeat before
        // final timeout revalidation.
        //
        // The synthetic future timestamp prevents
        // repeated expiration during this test.
        if (candidate.workerId ==
            context->refreshedWorkerId)
        {
            if (!context->registry->updateHeartbeat(
                candidate.workerId,
                candidate.sessionId,
                nowMs + 60000))
            {
                return ERROR_INVALID_DATA;
            }
        }

        if (context->expiredCount >= 4)
        {
            return WSAENOBUFS;
        }

        WorkerEntry previous;

        const int result =
            context->registry->expireWorker(
                candidate,
                nowMs,
                timeoutMs,
                previous,
                expired
            );

        if (result != 0)
        {
            return result;
        }

        if (expired)
        {
            context->expiredStates[
                context->expiredCount
            ] = previous;

            ++context->expiredCount;
        }

        return 0;
    }

    uint64_t registerWorker(
        WorkerRegistry& registry,
        uint64_t workerId,
        uint64_t heartbeatTimeMs)
    {
        uint64_t sessionId = 0;

        checkResult(
            registry.registerWorker(
                workerId,
                static_cast<SOCKET>(
                    100 + workerId
                    ),
                heartbeatTimeMs,
                sessionId),
            "Worker registration failed"
        );

        check(
            sessionId != 0,
            "Invalid worker session identifier"
        );

        return sessionId;
    }

    WorkerEntry getWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        WorkerEntry worker;

        check(
            registry.getWorker(
                workerId,
                worker),
            "Worker metadata unavailable"
        );

        return worker;
    }

    const WorkerEntry* findExpiredWorker(
        const TimeoutContext& context,
        uint64_t workerId)
    {
        for (std::size_t i = 0;
            i < context.expiredCount;
            ++i)
        {
            if (context.expiredStates[i].workerId ==
                workerId)
            {
                return &context.expiredStates[i];
            }
        }

        return nullptr;
    }

    void checkFreeWorkerSignals(
        WorkerRegistry& registry,
        std::size_t expected)
    {
        check(
            registry.getFreeQueueSize() ==
            expected,
            "Incorrect physical free worker queue size"
        );

        HANDLE semaphore =
            registry.getFreeWorkersSemaphore();

        check(
            semaphore != nullptr,
            "Free worker semaphore unavailable"
        );

        for (std::size_t i = 0;
            i < expected;
            ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore,
                    0
                ) == WAIT_OBJECT_0,
                "Missing free worker semaphore signal"
            );
        }

        check(
            WaitForSingleObject(
                semaphore,
                0
            ) == WAIT_TIMEOUT,
            "Unexpected free worker semaphore signal"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    static_cast<LONG>(expected),
                    nullptr
                ) != FALSE,
                "Free worker semaphore restoration failed"
            );
        }
    }

    void checkMonitorHealth(
        WorkerMonitorThread& monitor)
    {
        const WorkerMonitorStatistics statistics =
            monitor.getStatistics();

        check(
            statistics.running,
            "Monitor stopped unexpectedly"
        );

        checkResult(
            statistics.lastError,
            "Monitor internal failure"
        );
    }

    void testMonitorLifecycle()
    {
        WorkerRegistry registry;

        TimeoutContext context;

        context.registry =
            &registry;

        WorkerMonitorThread monitor(
            registry,
            handleTimeout,
            &context
        );

        check(
            !monitor.getStatistics().running,
            "Monitor is initially running"
        );

        checkResult(
            monitor.stop(),
            "Inactive monitor stop failed"
        );

        // Use a long interval to verify that
        // the stop event interrupts waiting.
        checkResult(
            monitor.start(
                60000,
                60000),
            "Monitor startup failed"
        );

        check(
            monitor.start() == WSAEALREADY,
            "Duplicate monitor startup accepted"
        );

        checkMonitorHealth(
            monitor
        );

        const uint64_t started =
            GetTickCount64();

        checkResult(
            monitor.stop(),
            "Monitor shutdown failed"
        );

        check(
            GetTickCount64() - started <
            TEST_TIMEOUT_MS,
            "Monitor stop event did not interrupt waiting"
        );

        const WorkerMonitorStatistics first =
            monitor.getStatistics();

        check(
            !first.running &&

            first.scanCycles == 0 &&

            first.detectedCandidates == 0 &&

            first.expiredWorkers == 0 &&

            first.skippedCandidates == 0 &&

            first.lastError == 0,
            "Incorrect stopped monitor statistics"
        );

        // Verify a normal restart.
        checkResult(
            monitor.start(
                SCAN_INTERVAL_MS,
                HEARTBEAT_TIMEOUT_MS),
            "Monitor restart failed"
        );

        waitUntil(
            [&]()
            {
                checkMonitorHealth(
                    monitor
                );

                return monitor.getStatistics()
                    .scanCycles >= 2;
            },
            "Periodic monitor scans timed out"
        );

        checkResult(
            monitor.stop(),
            "Restarted monitor shutdown failed"
        );

        checkResult(
            monitor.stop(),
            "Repeated monitor shutdown failed"
        );

        const WorkerMonitorStatistics final =
            monitor.getStatistics();

        check(
            !final.running &&

            final.scanCycles >= 2 &&

            final.detectedCandidates == 0 &&

            final.expiredWorkers == 0 &&

            final.skippedCandidates == 0 &&

            final.lastError == 0,

            "Incorrect idle monitor statistics"
        );

        check(
            context.expiredCount == 0,
            "Empty registry produced expired workers"
        );

        std::cout
            << "[PASS] Monitor thread lifecycle and restart test\n";
    }

    void testAutomaticTimeoutDetection()
    {
        WorkerRegistry registry;

        // Register two expired workers.
        const uint64_t busySession =
            registerWorker(
                registry,
                7,
                0
            );

        const uint64_t freeSession =
            registerWorker(
                registry,
                8,
                0
            );

        // A synthetic future heartbeat keeps this
        // worker healthy throughout the test.
        const uint64_t healthySession =
            registerWorker(
                registry,
                9,
                GetTickCount64() + 60000
            );

        WorkerReservation reservation;

        checkResult(
            registry.reserveFreeWorker(
                501,
                reservation),
            "Worker reservation failed"
        );

        check(
            reservation.workerId == 7 &&
            reservation.sessionId == busySession,
            "Incorrect busy worker reservation"
        );

        TimeoutContext context;

        context.registry =
            &registry;

        WorkerMonitorThread monitor(
            registry,
            handleTimeout,
            &context
        );

        checkResult(
            monitor.start(
                SCAN_INTERVAL_MS,
                HEARTBEAT_TIMEOUT_MS),
            "Monitor startup failed"
        );

        waitUntil(
            [&]()
            {
                checkMonitorHealth(
                    monitor
                );

                return
                    monitor.getStatistics()
                    .expiredWorkers == 2;
            },
            "Automatic worker expiration timed out"
        );

        // Allow additional scans to verify that
        // DEAD workers are not expired twice.
        const uint64_t previousScans =
            monitor.getStatistics().scanCycles;

        waitUntil(
            [&]()
            {
                checkMonitorHealth(
                    monitor
                );

                return
                    monitor.getStatistics()
                    .scanCycles >=
                    previousScans + 2;
            },
            "Repeated monitor scans timed out"
        );

        checkResult(
            monitor.stop(),
            "Monitor shutdown failed"
        );

        const WorkerMonitorStatistics statistics =
            monitor.getStatistics();

        check(
            !statistics.running &&

            statistics.detectedCandidates == 2 &&

            statistics.expiredWorkers == 2 &&

            statistics.skippedCandidates == 0 &&

            statistics.lastError == 0,
            "Incorrect automatic timeout statistics"
        );

        check(
            context.expiredCount == 2,
            "Incorrect timeout handler count"
        );

        const WorkerEntry* busy =
            findExpiredWorker(
                context,
                7
            );

        const WorkerEntry* free =
            findExpiredWorker(
                context,
                8
            );

        check(
            busy != nullptr &&
            free != nullptr,
            "Expired worker metadata unavailable"
        );

        check(
            busy->status ==
            WorkerStatus::BUSY &&

            busy->sessionId ==
            busySession &&

            busy->currentRequestId == 501 &&

            busy->currentReservationId ==
            reservation.reservationId,
            "Busy worker assignment metadata was lost"
        );

        check(
            free->status ==
            WorkerStatus::FREE &&

            free->sessionId ==
            freeSession &&

            free->currentRequestId == 0 &&

            free->currentReservationId == 0,
            "Incorrect expired free worker metadata"
        );

        check(
            getWorker(
                registry,
                7
            ).status == WorkerStatus::DEAD &&

            getWorker(
                registry,
                8
            ).status == WorkerStatus::DEAD,
            "Expired workers remained active"
        );

        const WorkerEntry healthy =
            getWorker(
                registry,
                9
            );

        check(
            healthy.status ==
            WorkerStatus::FREE &&

            healthy.sessionId ==
            healthySession &&

            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 1,
            "Healthy worker was incorrectly invalidated"
        );

        // One stale free token and one healthy free token.
        checkFreeWorkerSignals(
            registry,
            2
        );

        WorkerReservation healthyReservation;

        checkResult(
            registry.reserveFreeWorker(
                502,
                healthyReservation),
            "Healthy worker reservation failed"
        );

        check(
            healthyReservation.workerId == 9 &&

            healthyReservation.sessionId ==
            healthySession,
            "Dispatcher selected an expired worker"
        );

        checkFreeWorkerSignals(
            registry,
            0
        );

        checkResult(
            registry.releaseReservation(
                healthyReservation),
            "Healthy worker reservation release failed"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        checkResult(
            registry.getFatalError(),
            "Registry failure after timeout detection"
        );

        std::cout
            << "       Detected candidates: "
            << statistics.detectedCandidates
            << "\n"

            << "       Expired workers: "
            << statistics.expiredWorkers
            << "\n"

            << "       Healthy workers: "
            << registry.getActiveWorkerCount()
            << "\n"

            << "       Preserved request ID: "
            << busy->currentRequestId
            << "\n";

        std::cout
            << "[PASS] Automatic FREE and BUSY worker timeout test\n";
    }

    void testRefreshedCandidateProtection()
    {
        WorkerRegistry registry;

        const uint64_t session =
            registerWorker(
                registry,
                1,
                0
            );

        TimeoutContext context;

        context.registry =
            &registry;

        context.refreshedWorkerId = 1;

        WorkerMonitorThread monitor(
            registry,
            handleTimeout,
            &context
        );

        checkResult(
            monitor.start(
                SCAN_INTERVAL_MS,
                HEARTBEAT_TIMEOUT_MS),
            "Monitor startup failed"
        );

        waitUntil(
            [&]()
            {
                checkMonitorHealth(
                    monitor
                );

                return
                    monitor.getStatistics()
                    .skippedCandidates == 1;
            },
            "Refreshed candidate was not processed"
        );

        checkResult(
            monitor.stop(),
            "Monitor shutdown failed"
        );

        const WorkerMonitorStatistics statistics =
            monitor.getStatistics();

        const WorkerEntry worker =
            getWorker(
                registry,
                1
            );

        check(
            statistics.detectedCandidates == 1 &&

            statistics.expiredWorkers == 0 &&

            statistics.skippedCandidates == 1 &&

            statistics.lastError == 0 &&

            context.expiredCount == 0,
            "Refreshed candidate was incorrectly expired"
        );

        check(
            worker.sessionId == session &&

            worker.status ==
            WorkerStatus::FREE &&

            worker.lastHeartbeatMs > 0 &&

            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 1,
            "Refreshed worker state was corrupted"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        std::cout
            << "       Skipped candidates: "
            << statistics.skippedCandidates
            << "\n";

        std::cout
            << "[PASS] Monitor refreshed heartbeat protection test\n";
    }

    void testHandlerFailure()
    {
        WorkerRegistry registry;

        const uint64_t session =
            registerWorker(
                registry,
                1,
                0
            );

        TimeoutContext context;

        context.registry =
            &registry;

        context.injectedError =
            ERROR_INVALID_DATA;

        WorkerMonitorThread monitor(
            registry,
            handleTimeout,
            &context
        );

        checkResult(
            monitor.start(
                SCAN_INTERVAL_MS,
                HEARTBEAT_TIMEOUT_MS),
            "Monitor startup failed"
        );

        waitUntil(
            [&]()
            {
                return
                    !monitor.getStatistics()
                    .running;
            },
            "Monitor did not stop after handler failure"
        );

        const WorkerMonitorStatistics statistics =
            monitor.getStatistics();

        check(
            statistics.lastError ==
            ERROR_INVALID_DATA &&

            statistics.detectedCandidates == 1 &&

            statistics.expiredWorkers == 0 &&

            statistics.skippedCandidates == 0 &&

            context.expiredCount == 0,
            "Handler failure was not preserved"
        );

        check(
            monitor.stop() ==
            ERROR_INVALID_DATA,
            "Monitor lost its terminal error"
        );

        check(
            monitor.start() ==
            ERROR_INVALID_DATA,
            "Failed monitor restarted"
        );

        const WorkerEntry worker =
            getWorker(
                registry,
                1
            );

        check(
            worker.sessionId == session &&

            worker.status ==
            WorkerStatus::FREE &&

            registry.getFatalError() == 0,
            "Handler failure corrupted worker state"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        std::cout
            << "[PASS] Monitor timeout handler failure test\n";
    }

    void testInvalidConfiguration()
    {
        WorkerRegistry registry;

        TimeoutContext context;

        context.registry =
            &registry;

        WorkerMonitorThread monitor(
            registry,
            handleTimeout,
            &context
        );

        check(
            monitor.start(
                0,
                HEARTBEAT_TIMEOUT_MS
            ) == WSAEINVAL,
            "Zero scan interval accepted"
        );

        check(
            monitor.start(
                INFINITE,
                HEARTBEAT_TIMEOUT_MS
            ) == WSAEINVAL,
            "Infinite scan interval accepted"
        );

        check(
            monitor.start(
                SCAN_INTERVAL_MS,
                0
            ) == WSAEINVAL,
            "Zero heartbeat timeout accepted"
        );

        check(
            monitor.start(
                SCAN_INTERVAL_MS,
                INFINITE
            ) == WSAEINVAL,
            "Infinite heartbeat timeout accepted"
        );

        check(
            monitor.start(
                200,
                100
            ) == WSAEINVAL,
            "Excessive scan interval accepted"
        );

        check(
            !monitor.getStatistics().running,
            "Invalid configuration started monitor"
        );

        checkResult(
            monitor.stop(),
            "Invalid monitor cleanup failed"
        );

        WorkerMonitorThread missingHandler(
            registry,
            nullptr,
            nullptr
        );

        check(
            missingHandler.start() ==
            WSAEINVAL,
            "Missing timeout handler accepted"
        );

        WorkerRegistry invalidRegistry(0);

        TimeoutContext invalidContext;

        invalidContext.registry =
            &invalidRegistry;

        WorkerMonitorThread invalidMonitor(
            invalidRegistry,
            handleTimeout,
            &invalidContext
        );

        check(
            invalidMonitor.start() ==
            WSAEINVAL,
            "Invalid worker registry accepted"
        );

        checkResult(
            invalidMonitor.stop(),
            "Invalid registry monitor cleanup failed"
        );

        // Valid startup must remain possible.
        checkResult(
            monitor.start(
                SCAN_INTERVAL_MS,
                HEARTBEAT_TIMEOUT_MS),
            "Valid monitor configuration failed"
        );

        checkResult(
            monitor.stop(),
            "Valid monitor cleanup failed"
        );

        std::cout
            << "[PASS] Invalid monitor configuration test\n";
    }
}

// Runs worker monitor thread tests.
void runWorkerMonitorThreadTests()
{
    testMonitorLifecycle();

    testAutomaticTimeoutDetection();

    testRefreshedCandidateProtection();

    testHandlerFailure();

    testInvalidConfiguration();

    std::cout
        << "All worker monitor thread tests passed.\n";
}