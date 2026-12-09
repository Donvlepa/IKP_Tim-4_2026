#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>

#include "WorkerRegistry.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr uint32_t HEARTBEAT_TIMEOUT_MS =
        Constants::HEARTBEAT_TIMEOUT_MS;

    constexpr DWORD TEST_TIMEOUT_MS = 5000;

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

    uint64_t registerWorker(
        WorkerRegistry& registry,
        uint64_t workerId,
        uint64_t heartbeatTime)
    {
        uint64_t sessionId = 0;

        const SOCKET socketHandle =
            static_cast<SOCKET>(
                100 + workerId
                );

        checkResult(
            registry.registerWorker(
                workerId,
                socketHandle,
                heartbeatTime,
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
            "Worker record unavailable"
        );

        return worker;
    }

    WorkerReservation reserveWorker(
        WorkerRegistry& registry,
        uint64_t requestId)
    {
        WorkerReservation reservation;

        checkResult(
            registry.reserveFreeWorker(
                requestId,
                reservation),
            "Worker reservation failed"
        );

        return reservation;
    }

    WorkerHeartbeatTimeout makeCandidate(
        uint64_t workerId,
        uint64_t sessionId,
        uint64_t heartbeatTime)
    {
        WorkerHeartbeatTimeout candidate;

        candidate.workerId =
            workerId;

        candidate.sessionId =
            sessionId;

        candidate.lastHeartbeatMs =
            heartbeatTime;

        return candidate;
    }

    WorkerHeartbeatTimeout collectOne(
        WorkerRegistry& registry,
        uint64_t nowMs)
    {
        WorkerHeartbeatTimeout candidate;

        std::size_t count = 0;

        checkResult(
            registry.collectExpiredWorkers(
                nowMs,
                HEARTBEAT_TIMEOUT_MS,
                &candidate,
                1,
                count),
            "Heartbeat timeout collection failed"
        );

        check(
            count == 1,
            "Expected exactly one heartbeat timeout"
        );

        return candidate;
    }

    bool containsWorker(
        const WorkerHeartbeatTimeout* candidates,
        std::size_t count,
        uint64_t workerId,
        uint64_t sessionId,
        uint64_t heartbeatTime)
    {
        for (std::size_t i = 0;
            i < count;
            ++i)
        {
            if (candidates[i].workerId ==
                workerId &&

                candidates[i].sessionId ==
                sessionId &&

                candidates[i].lastHeartbeatMs ==
                heartbeatTime)
            {
                return true;
            }
        }

        return false;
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

        const HANDLE semaphore =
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

    void testHeartbeatTimeoutBoundary()
    {
        WorkerRegistry registry;

        const uint64_t sessionId =
            registerWorker(
                registry,
                1,
                1000
            );

        WorkerHeartbeatTimeout candidate;

        std::size_t count = 0;

        // A future heartbeat timestamp must not
        // cause unsigned subtraction underflow.
        checkResult(
            registry.collectExpiredWorkers(
                999,
                HEARTBEAT_TIMEOUT_MS,
                &candidate,
                1,
                count),
            "Future heartbeat check failed"
        );

        check(
            count == 0,
            "Future heartbeat incorrectly expired"
        );

        const uint64_t beforeTimeout =
            1000 +
            HEARTBEAT_TIMEOUT_MS - 1;

        checkResult(
            registry.collectExpiredWorkers(
                beforeTimeout,
                HEARTBEAT_TIMEOUT_MS,
                &candidate,
                1,
                count),
            "Pre-timeout collection failed"
        );

        check(
            count == 0,
            "Worker expired before timeout"
        );

        const uint64_t exactTimeout =
            1000 +
            HEARTBEAT_TIMEOUT_MS;

        candidate =
            collectOne(
                registry,
                exactTimeout
            );

        check(
            candidate.workerId == 1 &&

            candidate.sessionId ==
            sessionId &&

            candidate.lastHeartbeatMs == 1000,
            "Incorrect timeout candidate"
        );

        check(
            getWorker(
                registry,
                1
            ).status == WorkerStatus::FREE,
            "Collection modified worker state"
        );

        WorkerEntry previous;

        previous.workerId = 999;

        bool expired = true;

        checkResult(
            registry.expireWorker(
                candidate,
                beforeTimeout,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Pre-timeout revalidation failed"
        );

        check(
            !expired &&
            previous.workerId == 999,
            "Worker expired during early revalidation"
        );

        checkResult(
            registry.expireWorker(
                candidate,
                exactTimeout,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Exact timeout expiration failed"
        );

        check(
            expired &&

            previous.status ==
            WorkerStatus::FREE &&

            previous.workerId == 1 &&

            previous.sessionId ==
            sessionId,
            "Incorrect expired worker state"
        );

        check(
            registry.getActiveWorkerCount() == 0 &&

            registry.getFreeWorkerCount() == 0,
            "Expired worker remained active"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        std::cout
            << "       Timeout boundary: "
            << HEARTBEAT_TIMEOUT_MS - 1
            << " ms -> ACTIVE\n"

            << "       Timeout boundary: "
            << HEARTBEAT_TIMEOUT_MS
            << " ms -> DEAD\n";

        std::cout
            << "[PASS] Worker heartbeat timeout boundary test\n";
    }

    void testMixedWorkerTimeoutCollection()
    {
        WorkerRegistry registry;

        const uint64_t firstSession =
            registerWorker(
                registry,
                1,
                1000
            );

        const uint64_t secondSession =
            registerWorker(
                registry,
                2,
                1200
            );

        registerWorker(
            registry,
            3,
            2000
        );

        const uint64_t fourthSession =
            registerWorker(
                registry,
                4,
                500
            );

        const WorkerReservation reservation =
            reserveWorker(
                registry,
                101
            );

        check(
            reservation.workerId == 1,
            "Incorrect busy worker reservation"
        );

        WorkerEntry previous;

        check(
            registry.markDead(
                4,
                fourthSession,
                previous),
            "Worker invalidation failed"
        );

        WorkerHeartbeatTimeout candidates[4];

        std::size_t count = 0;

        checkResult(
            registry.collectExpiredWorkers(
                4200,
                HEARTBEAT_TIMEOUT_MS,
                candidates,
                4,
                count),
            "Mixed worker collection failed"
        );

        check(
            count == 2,
            "Incorrect mixed timeout count"
        );

        check(
            containsWorker(
                candidates,
                count,
                1,
                firstSession,
                1000),
            "Expired BUSY worker was not detected"
        );

        check(
            containsWorker(
                candidates,
                count,
                2,
                secondSession,
                1200),
            "Expired FREE worker was not detected"
        );

        check(
            getWorker(
                registry,
                1
            ).status == WorkerStatus::BUSY &&

            getWorker(
                registry,
                2
            ).status == WorkerStatus::FREE &&

            getWorker(
                registry,
                3
            ).status == WorkerStatus::FREE &&

            getWorker(
                registry,
                4
            ).status == WorkerStatus::DEAD,
            "Collection changed worker states"
        );

        check(
            registry.getActiveWorkerCount() == 3 &&

            registry.getFreeWorkerCount() == 2,
            "Incorrect active worker counters"
        );

        checkFreeWorkerSignals(
            registry,
            3
        );

        std::cout
            << "       Expired FREE workers: 1\n"
            << "       Expired BUSY workers: 1\n"
            << "       Healthy workers: 1\n"
            << "       Previously DEAD workers: 1\n";

        std::cout
            << "[PASS] Mixed worker heartbeat collection test\n";
    }

    void testCollectionCapacity()
    {
        WorkerRegistry registry;

        const uint64_t firstSession =
            registerWorker(
                registry,
                1,
                1000
            );

        const uint64_t secondSession =
            registerWorker(
                registry,
                2,
                1000
            );

        WorkerHeartbeatTimeout candidate =
            makeCandidate(
                999,
                888,
                777
            );

        std::size_t count = 0;

        check(
            registry.collectExpiredWorkers(
                4000,
                HEARTBEAT_TIMEOUT_MS,
                &candidate,
                1,
                count
            ) == WSAENOBUFS,
            "Insufficient timeout buffer accepted"
        );

        check(
            count == 2 &&

            candidate.workerId == 999 &&

            candidate.sessionId == 888 &&

            candidate.lastHeartbeatMs == 777,
            "Insufficient capacity modified output"
        );

        check(
            registry.collectExpiredWorkers(
                4000,
                HEARTBEAT_TIMEOUT_MS,
                nullptr,
                0,
                count
            ) == WSAENOBUFS &&

            count == 2,
            "Timeout capacity query failed"
        );

        WorkerHeartbeatTimeout candidates[2];

        checkResult(
            registry.collectExpiredWorkers(
                4000,
                HEARTBEAT_TIMEOUT_MS,
                candidates,
                2,
                count),
            "Sufficient timeout buffer rejected"
        );

        check(
            count == 2 &&

            containsWorker(
                candidates,
                count,
                1,
                firstSession,
                1000) &&

            containsWorker(
                candidates,
                count,
                2,
                secondSession,
                1000),
            "Incorrect collected candidates"
        );

        checkResult(
            registry.collectExpiredWorkers(
                1000,
                HEARTBEAT_TIMEOUT_MS,
                nullptr,
                0,
                count),
            "Empty timeout capacity query failed"
        );

        check(
            count == 0,
            "Healthy workers were collected"
        );

        check(
            registry.getFatalError() == 0,
            "Capacity error corrupted registry health"
        );

        checkFreeWorkerSignals(
            registry,
            2
        );

        std::cout
            << "[PASS] Heartbeat collection capacity test\n";
    }

    void testRefreshedHeartbeat()
    {
        WorkerRegistry registry;

        const uint64_t sessionId =
            registerWorker(
                registry,
                1,
                1000
            );

        const WorkerHeartbeatTimeout candidate =
            collectOne(
                registry,
                4000
            );

        check(
            registry.updateHeartbeat(
                1,
                sessionId,
                4100),
            "Heartbeat refresh failed"
        );

        // An older heartbeat must not move time backwards.
        check(
            registry.updateHeartbeat(
                1,
                sessionId,
                3900),
            "Older heartbeat update failed"
        );

        WorkerEntry previous;

        previous.workerId = 999;

        bool expired = true;

        checkResult(
            registry.expireWorker(
                candidate,
                4200,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Refreshed heartbeat revalidation failed"
        );

        check(
            !expired &&

            previous.workerId == 999 &&

            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 1,
            "Refreshed worker was incorrectly expired"
        );

        // Even when enough time has passed again,
        // a stale candidate must not be reused.
        checkResult(
            registry.expireWorker(
                candidate,
                7100,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Stale heartbeat candidate check failed"
        );

        check(
            !expired,
            "Stale heartbeat candidate was reused"
        );

        const WorkerEntry current =
            getWorker(
                registry,
                1
            );

        check(
            current.status ==
            WorkerStatus::FREE &&

            current.lastHeartbeatMs == 4100,
            "Incorrect refreshed heartbeat state"
        );

        const WorkerHeartbeatTimeout refreshed =
            collectOne(
                registry,
                7100
            );

        check(
            refreshed.lastHeartbeatMs == 4100 &&

            refreshed.sessionId ==
            sessionId,
            "Incorrect refreshed timeout candidate"
        );

        checkResult(
            registry.expireWorker(
                refreshed,
                7100,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Refreshed timeout expiration failed"
        );

        check(
            expired &&

            previous.lastHeartbeatMs == 4100,
            "Fresh timeout candidate was not expired"
        );

        std::cout
            << "[PASS] Refreshed heartbeat protection test\n";
    }

    void testFreeWorkerTimeoutAndReconnect()
    {
        WorkerRegistry registry;

        const uint64_t oldSession =
            registerWorker(
                registry,
                1,
                1000
            );

        FreeWorkerToken oldToken;

        check(
            registry.peekFreeWorker(
                oldToken),
            "Old free worker token unavailable"
        );

        check(
            registry.isFreeWorker(
                oldToken),
            "Initial free worker token invalid"
        );

        const WorkerHeartbeatTimeout candidate =
            collectOne(
                registry,
                4000
            );

        WorkerEntry previous;

        bool expired = false;

        checkResult(
            registry.expireWorker(
                candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Free worker expiration failed"
        );

        check(
            expired &&

            previous.sessionId ==
            oldSession &&

            previous.status ==
            WorkerStatus::FREE &&

            previous.workerSocket ==
            static_cast<SOCKET>(101),
            "Incorrect previous free worker state"
        );

        const WorkerEntry dead =
            getWorker(
                registry,
                1
            );

        check(
            dead.status ==
            WorkerStatus::DEAD &&

            dead.workerSocket ==
            INVALID_SOCKET &&

            dead.currentRequestId == 0 &&

            dead.currentReservationId == 0 &&

            registry.getActiveWorkerCount() == 0 &&

            registry.getFreeWorkerCount() == 0,
            "Incorrect dead worker state"
        );

        check(
            !registry.isFreeWorker(
                oldToken),
            "Expired worker token remained valid"
        );

        check(
            !registry.updateHeartbeat(
                1,
                oldSession,
                4100),
            "Dead worker accepted a heartbeat"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        WorkerEntry duplicate;

        duplicate.workerId = 999;

        checkResult(
            registry.expireWorker(
                candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                duplicate,
                expired),
            "Duplicate expiration failed"
        );

        check(
            !expired &&
            duplicate.workerId == 999,
            "Worker expired twice"
        );

        const uint64_t newSession =
            registerWorker(
                registry,
                1,
                5000
            );

        check(
            newSession != oldSession,
            "Worker session identifier was reused"
        );

        checkResult(
            registry.expireWorker(
                candidate,
                9000,
                HEARTBEAT_TIMEOUT_MS,
                duplicate,
                expired),
            "Old session candidate check failed"
        );

        check(
            !expired,
            "Old timeout invalidated a new session"
        );

        check(
            !registry.updateHeartbeat(
                1,
                oldSession,
                9000),
            "Old session updated a new heartbeat"
        );

        const WorkerEntry current =
            getWorker(
                registry,
                1
            );

        check(
            current.sessionId ==
            newSession &&

            current.status ==
            WorkerStatus::FREE &&

            current.lastHeartbeatMs == 5000,
            "New worker session was corrupted"
        );

        checkFreeWorkerSignals(
            registry,
            2
        );

        const WorkerReservation reservation =
            reserveWorker(
                registry,
                200
            );

        check(
            reservation.workerId == 1 &&

            reservation.sessionId ==
            newSession,
            "Dispatcher selected a stale worker token"
        );

        checkFreeWorkerSignals(
            registry,
            0
        );

        checkResult(
            registry.releaseReservation(
                reservation),
            "New worker reservation release failed"
        );

        check(
            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 1,
            "Incorrect reconnected worker counters"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        std::cout
            << "       Old worker session: "
            << oldSession << "\n"

            << "       New worker session: "
            << newSession << "\n";

        std::cout
            << "[PASS] Free worker timeout and reconnect test\n";
    }

    void testBusyWorkerTimeout()
    {
        WorkerRegistry registry;

        const uint64_t sessionId =
            registerWorker(
                registry,
                7,
                1000
            );

        const WorkerReservation reservation =
            reserveWorker(
                registry,
                501
            );

        const WorkerHeartbeatTimeout candidate =
            collectOne(
                registry,
                4000
            );

        WorkerEntry previous;

        bool expired = false;

        checkResult(
            registry.expireWorker(
                candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired),
            "Busy worker expiration failed"
        );

        check(
            expired &&

            previous.workerId == 7 &&

            previous.sessionId ==
            sessionId &&

            previous.status ==
            WorkerStatus::BUSY &&

            previous.currentRequestId ==
            reservation.requestId &&

            previous.currentReservationId ==
            reservation.reservationId &&

            previous.workerSocket ==
            static_cast<SOCKET>(107),
            "Busy worker recovery metadata was lost"
        );

        const WorkerEntry dead =
            getWorker(
                registry,
                7
            );

        check(
            dead.status ==
            WorkerStatus::DEAD &&

            dead.workerSocket ==
            INVALID_SOCKET &&

            dead.currentRequestId == 0 &&

            dead.currentReservationId == 0 &&

            registry.getActiveWorkerCount() == 0 &&

            registry.getFreeWorkerCount() == 0,
            "Incorrect expired busy worker state"
        );

        WorkerSendLease lease;

        check(
            registry.acquireSendLease(
                reservation,
                lease
            ) == WSAEINVAL,
            "Expired worker acquired a send lease"
        );

        check(
            !lease.isActive() &&

            registry.releaseReservation(
                reservation
            ) == WSAEINVAL,
            "Expired reservation was released"
        );

        checkFreeWorkerSignals(
            registry,
            0
        );

        check(
            registry.getFatalError() == 0,
            "Busy worker expiration corrupted registry health"
        );

        std::cout
            << "       Expired worker ID: "
            << previous.workerId << "\n"

            << "       Preserved request ID: "
            << previous.currentRequestId << "\n"

            << "       Preserved reservation ID: "
            << previous.currentReservationId
            << "\n";

        std::cout
            << "[PASS] Busy worker timeout metadata preservation test\n";
    }

    struct ExpirationContext
    {
        WorkerRegistry* registry = nullptr;

        WorkerHeartbeatTimeout candidate;

        WorkerEntry previousState;

        HANDLE enteredEvent = nullptr;

        bool expired = false;

        int error = 0;
    };

    unsigned __stdcall expirationThread(
        void* parameter)
    {
        ExpirationContext* context =
            static_cast<ExpirationContext*>(
                parameter
                );

        if (!SetEvent(
            context->enteredEvent))
        {
            context->error =
                static_cast<int>(
                    GetLastError()
                    );

            return 1;
        }

        context->error =
            context->registry->expireWorker(
                context->candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                context->previousState,
                context->expired
            );

        return context->error == 0
            ? 0
            : 1;
    }

    void testTimeoutDuringActiveLease()
    {
        WorkerRegistry registry;

        const uint64_t sessionId =
            registerWorker(
                registry,
                9,
                1000
            );

        const WorkerReservation reservation =
            reserveWorker(
                registry,
                701
            );

        WorkerSendLease lease;

        checkResult(
            registry.acquireSendLease(
                reservation,
                lease),
            "Worker send lease acquisition failed"
        );

        ExpirationContext context;

        context.registry =
            &registry;

        context.candidate =
            collectOne(
                registry,
                4000
            );

        context.previousState.workerId =
            999;

        context.enteredEvent =
            CreateEventW(
                nullptr,
                TRUE,
                FALSE,
                nullptr
            );

        check(
            context.enteredEvent != nullptr,
            "Expiration event creation failed"
        );

        HANDLE thread =
            reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    expirationThread,
                    &context,
                    0,
                    nullptr
                )
                );

        check(
            thread != nullptr,
            "Expiration thread creation failed"
        );

        check(
            WaitForSingleObject(
                context.enteredEvent,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Expiration thread did not start"
        );

        check(
            WaitForSingleObject(
                thread,
                50
            ) == WAIT_TIMEOUT,
            "Expiration bypassed an active send lease"
        );

        check(
            getWorker(
                registry,
                9
            ).status == WorkerStatus::BUSY,
            "Worker was invalidated during an active lease"
        );

        // Simulate a heartbeat received while
        // expiration is waiting for the session lock.
        check(
            registry.updateHeartbeat(
                9,
                sessionId,
                4000),
            "Concurrent heartbeat update failed"
        );

        lease.release();

        check(
            WaitForSingleObject(
                thread,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Expiration thread join failed"
        );

        check(
            CloseHandle(thread) != FALSE,
            "Expiration thread cleanup failed"
        );

        check(
            CloseHandle(
                context.enteredEvent
            ) != FALSE,
            "Expiration event cleanup failed"
        );

        checkResult(
            context.error,
            "Concurrent expiration failed"
        );

        check(
            !context.expired &&

            context.previousState.workerId ==
            999,
            "Refreshed worker expired after lease release"
        );

        const WorkerEntry current =
            getWorker(
                registry,
                9
            );

        check(
            current.status ==
            WorkerStatus::BUSY &&

            current.lastHeartbeatMs == 4000 &&

            current.currentRequestId == 701 &&

            current.currentReservationId ==
            reservation.reservationId,
            "Concurrent expiration changed worker state"
        );

        checkResult(
            registry.releaseReservation(
                reservation),
            "Protected reservation release failed"
        );

        check(
            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 1,
            "Incorrect protected worker counters"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        std::cout
            << "[PASS] Heartbeat expiration and active lease synchronization test\n";
    }

    void testInvalidConfiguration()
    {
        WorkerRegistry registry;

        const uint64_t sessionId =
            registerWorker(
                registry,
                1,
                1000
            );

        WorkerHeartbeatTimeout candidate;

        std::size_t count = 999;

        check(
            registry.collectExpiredWorkers(
                4000,
                0,
                &candidate,
                1,
                count
            ) == WSAEINVAL &&

            count == 0,
            "Zero heartbeat timeout accepted"
        );

        check(
            registry.collectExpiredWorkers(
                4000,
                INFINITE,
                &candidate,
                1,
                count
            ) == WSAEINVAL,
            "Infinite heartbeat timeout accepted"
        );

        check(
            registry.collectExpiredWorkers(
                4000,
                HEARTBEAT_TIMEOUT_MS,
                nullptr,
                1,
                count
            ) == WSAEINVAL,
            "Null timeout output accepted"
        );

        WorkerEntry previous;

        previous.workerId = 999;

        bool expired = true;

        candidate =
            makeCandidate(
                0,
                sessionId,
                1000
            );

        check(
            registry.expireWorker(
                candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired
            ) == WSAEINVAL &&

            !expired,
            "Invalid worker identity accepted"
        );

        candidate =
            makeCandidate(
                1,
                0,
                1000
            );

        check(
            registry.expireWorker(
                candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired
            ) == WSAEINVAL,
            "Invalid session identity accepted"
        );

        candidate =
            makeCandidate(
                1,
                sessionId,
                1000
            );

        check(
            registry.expireWorker(
                candidate,
                4000,
                0,
                previous,
                expired
            ) == WSAEINVAL,
            "Zero expiration timeout accepted"
        );

        check(
            registry.expireWorker(
                candidate,
                4000,
                INFINITE,
                previous,
                expired
            ) == WSAEINVAL,
            "Infinite expiration timeout accepted"
        );

        WorkerRegistry invalidRegistry(0);

        check(
            !invalidRegistry.isValid(),
            "Invalid worker registry became active"
        );

        check(
            invalidRegistry.collectExpiredWorkers(
                4000,
                HEARTBEAT_TIMEOUT_MS,
                &candidate,
                1,
                count
            ) == WSAEINVAL,
            "Invalid registry accepted timeout collection"
        );

        check(
            invalidRegistry.expireWorker(
                candidate,
                4000,
                HEARTBEAT_TIMEOUT_MS,
                previous,
                expired
            ) == WSAEINVAL,
            "Invalid registry accepted worker expiration"
        );

        check(
            !expired &&

            previous.workerId == 999 &&

            registry.getActiveWorkerCount() == 1 &&

            registry.getFreeWorkerCount() == 1 &&

            registry.getFatalError() == 0,
            "Invalid configuration modified worker state"
        );

        checkFreeWorkerSignals(
            registry,
            1
        );

        std::cout
            << "[PASS] Invalid heartbeat timeout configuration test\n";
    }
}

// Runs worker heartbeat timeout registry tests.
void runWorkerRegistryHeartbeatTests()
{
    testHeartbeatTimeoutBoundary();

    testMixedWorkerTimeoutCollection();

    testCollectionCapacity();

    testRefreshedHeartbeat();

    testFreeWorkerTimeoutAndReconnect();

    testBusyWorkerTimeout();

    testTimeoutDuringActiveLease();

    testInvalidConfiguration();

    std::cout
        << "All worker registry heartbeat tests passed.\n";
}