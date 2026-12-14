
#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>

#include "WorkerRegistry.h"
#include "TestSuites.h"

namespace
{
    // Checks a test condition.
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

    // Checks an operation result.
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

    // Registers a synthetic worker.
    uint64_t registerWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        uint64_t sessionId = 0;

        const SOCKET workerSocket =
            static_cast<SOCKET>(100 + workerId);

        checkResult(
            registry.registerWorker(
                workerId,
                workerSocket,
                1000,
                sessionId),
            "Worker registration failed"
        );

        check(
            sessionId != 0,
            "Invalid worker session ID"
        );

        return sessionId;
    }

    // Returns a synchronized worker record.
    WorkerEntry getWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        WorkerEntry information;

        check(
            registry.getWorker(
                workerId,
                information),
            "Worker record was not found"
        );

        return information;
    }

    // Reserves a worker for a request.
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

        check(
            reservation.requestId == requestId &&
            reservation.reservationId != 0,
            "Invalid reservation metadata"
        );

        return reservation;
    }

    // Checks and restores semaphore signals.
    // No concurrent operations may be active.
    void checkSemaphore(
        WorkerRegistry& registry,
        LONG expected)
    {
        HANDLE semaphore =
            registry.getFreeWorkersSemaphore();

        check(
            semaphore != nullptr,
            "Invalid worker semaphore"
        );

        for (LONG i = 0; i < expected; ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore, 0
                ) == WAIT_OBJECT_0,
                "Too few worker semaphore signals"
            );
        }

        check(
            WaitForSingleObject(
                semaphore, 0
            ) == WAIT_TIMEOUT,
            "Too many worker semaphore signals"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    expected,
                    nullptr
                ) != 0,
                "Semaphore restoration failed"
            );
        }
    }

    // Verifies registry counters and semaphore consistency.
    void checkState(
        WorkerRegistry& registry,
        std::size_t active,
        std::size_t free,
        std::size_t physical)
    {
        check(
            registry.isValid(),
            "Worker registry is unhealthy"
        );

        check(
            registry.getActiveWorkerCount() == active,
            "Incorrect active worker count"
        );

        check(
            registry.getFreeWorkerCount() == free,
            "Incorrect free worker count"
        );

        check(
            registry.getFreeQueueSize() == physical,
            "Incorrect physical queue size"
        );

        checkSemaphore(
            registry,
            static_cast<LONG>(physical)
        );
    }

    // Tests empty and invalid worker reservations.
    void testEmptyReservation()
    {
        WorkerRegistry registry;

        WorkerReservation reservation;

        reservation.workerId = 999;

        check(
            registry.reserveFreeWorker(
                1,
                reservation,
                0
            ) == WSAEWOULDBLOCK,
            "Empty reservation did not time out"
        );

        check(
            registry.reserveFreeWorker(
                1,
                reservation,
                10
            ) == WSAEWOULDBLOCK,
            "Timed reservation did not time out"
        );

        check(
            registry.reserveFreeWorker(
                0,
                reservation
            ) == WSAEINVAL,
            "Invalid request ID was accepted"
        );

        check(
            reservation.workerId == 999,
            "Failed reservation changed output"
        );

        check(
            registry.releaseReservation(
                reservation
            ) == WSAEINVAL,
            "Invalid release was accepted"
        );

        checkState(registry, 0, 0, 0);

        WorkerRegistry invalidRegistry(0);

        check(
            invalidRegistry.reserveFreeWorker(
                1,
                reservation
            ) == WSAEINVAL,
            "Invalid registry accepted reservation"
        );

        std::cout
            << "[PASS] Empty worker reservation test\n";
    }

    // Tests FIFO reservation and worker release.
    void testReservationAndRelease()
    {
        WorkerRegistry registry;

        const uint64_t session1 =
            registerWorker(registry, 1);

        registerWorker(registry, 2);
        registerWorker(registry, 3);

        checkState(registry, 3, 3, 3);

        const WorkerReservation first =
            reserveWorker(registry, 101);

        check(
            first.workerId == 1 &&
            first.sessionId == session1,
            "Incorrect FIFO worker reservation"
        );

        const WorkerEntry busy =
            getWorker(registry, 1);

        check(
            busy.status == WorkerStatus::BUSY &&
            busy.currentRequestId == 101 &&
            busy.currentReservationId ==
            first.reservationId,
            "Incorrect BUSY worker metadata"
        );

        check(
            busy.workerSocket != INVALID_SOCKET &&
            busy.lastHeartbeatMs == 1000,
            "Reservation changed connection metadata"
        );

        checkState(registry, 3, 2, 2);

        check(
            registry.updateHeartbeat(
                1, session1, 2000),
            "BUSY worker heartbeat was rejected"
        );

        checkResult(
            registry.releaseReservation(first),
            "Worker release failed"
        );

        const WorkerEntry released =
            getWorker(registry, 1);

        check(
            released.status == WorkerStatus::FREE &&
            released.currentRequestId == 0 &&
            released.currentReservationId == 0 &&
            released.lastHeartbeatMs == 2000,
            "Incorrect released worker metadata"
        );

        checkState(registry, 3, 3, 3);

        const WorkerReservation second =
            reserveWorker(registry, 102);

        const WorkerReservation third =
            reserveWorker(registry, 103);

        const WorkerReservation fourth =
            reserveWorker(registry, 104);

        check(
            second.workerId == 2 &&
            third.workerId == 3 &&
            fourth.workerId == 1,
            "Worker FIFO order was broken"
        );

        checkState(registry, 3, 0, 0);

        WorkerReservation unavailable;

        check(
            registry.reserveFreeWorker(
                105,
                unavailable
            ) == WSAEWOULDBLOCK,
            "BUSY worker was reserved again"
        );

        checkResult(
            registry.releaseReservation(second),
            "Second worker release failed"
        );

        checkResult(
            registry.releaseReservation(third),
            "Third worker release failed"
        );

        checkResult(
            registry.releaseReservation(fourth),
            "Fourth reservation release failed"
        );

        checkState(registry, 3, 3, 3);

        std::cout
            << "[PASS] Worker reservation and FIFO release test\n";
    }

    // Tests stale tokens after worker reconnection.
    void testStaleSessionTokens()
    {
        WorkerRegistry registry;

        const uint64_t oldSession =
            registerWorker(registry, 1);

        registerWorker(registry, 2);

        WorkerEntry previous;

        check(
            registry.markDead(
                1, oldSession, previous),
            "Worker disconnection failed"
        );

        const uint64_t newSession =
            registerWorker(registry, 1);

        check(
            newSession != oldSession,
            "Worker session ID was reused"
        );

        checkState(registry, 2, 2, 3);

        // The old session token must be discarded.
        const WorkerReservation first =
            reserveWorker(registry, 201);

        check(
            first.workerId == 2,
            "Stale session token was reserved"
        );

        checkState(registry, 2, 1, 1);

        const WorkerReservation second =
            reserveWorker(registry, 202);

        check(
            second.workerId == 1 &&
            second.sessionId == newSession,
            "Replacement worker was not reserved"
        );

        checkState(registry, 2, 0, 0);

        checkResult(
            registry.releaseReservation(first),
            "First worker cleanup failed"
        );

        checkResult(
            registry.releaseReservation(second),
            "Replacement worker cleanup failed"
        );

        checkState(registry, 2, 2, 2);

        std::cout
            << "       Old session: "
            << oldSession << "\n";

        std::cout
            << "       New session: "
            << newSession << "\n";

        std::cout
            << "[PASS] Stale worker session token test\n";
    }

    // Tests a queue containing only stale tokens.
    void testAllTokensStale()
    {
        WorkerRegistry registry;

        const uint64_t session1 =
            registerWorker(registry, 1);

        const uint64_t session2 =
            registerWorker(registry, 2);

        WorkerEntry previous;

        check(
            registry.markDead(
                1, session1, previous),
            "First worker disconnection failed"
        );

        check(
            registry.markDead(
                2, session2, previous),
            "Second worker disconnection failed"
        );

        checkState(registry, 0, 0, 2);

        WorkerReservation reservation;

        reservation.workerId = 999;

        check(
            registry.reserveFreeWorker(
                301,
                reservation
            ) == WSAEWOULDBLOCK,
            "Stale worker was reserved"
        );

        check(
            reservation.workerId == 999,
            "Stale reservation changed output"
        );

        checkState(registry, 0, 0, 0);

        check(
            registry.size() == 2,
            "Stale token cleanup removed worker records"
        );

        std::cout
            << "[PASS] All worker tokens stale test\n";
    }

    // Tests stale and duplicate reservation releases.
    void testReservationIdentity()
    {
        WorkerRegistry registry;

        registerWorker(registry, 1);

        const WorkerReservation first =
            reserveWorker(registry, 401);

        WorkerReservation invalid = first;

        invalid.requestId = 999;

        check(
            registry.releaseReservation(
                invalid
            ) == WSAEINVAL,
            "Incorrect request ID was accepted"
        );

        invalid = first;

        ++invalid.sessionId;

        check(
            registry.releaseReservation(
                invalid
            ) == WSAEINVAL,
            "Incorrect worker session was accepted"
        );

        checkState(registry, 1, 0, 0);

        checkResult(
            registry.releaseReservation(first),
            "First reservation release failed"
        );

        check(
            registry.releaseReservation(
                first
            ) == WSAEINVAL,
            "Duplicate release was accepted"
        );

        // Reserve the same worker for the same request again.
        const WorkerReservation second =
            reserveWorker(registry, 401);

        check(
            second.workerId == first.workerId &&
            second.sessionId == first.sessionId &&
            second.requestId == first.requestId &&
            second.reservationId != first.reservationId,
            "Reservation identifier was reused"
        );

        check(
            registry.releaseReservation(
                first
            ) == WSAEINVAL,
            "Stale reservation released a BUSY worker"
        );

        const WorkerEntry busy =
            getWorker(registry, 1);

        check(
            busy.status == WorkerStatus::BUSY &&
            busy.currentReservationId ==
            second.reservationId,
            "Stale release modified current reservation"
        );

        checkState(registry, 1, 0, 0);

        checkResult(
            registry.releaseReservation(second),
            "Current reservation release failed"
        );

        checkState(registry, 1, 1, 1);

        std::cout
            << "       First reservation: "
            << first.reservationId << "\n";

        std::cout
            << "       Second reservation: "
            << second.reservationId << "\n";

        std::cout
            << "[PASS] Worker reservation identity test\n";
    }

    // Tests disconnection of a BUSY worker.
    void testBusyWorkerDisconnection()
    {
        WorkerRegistry registry;

        const uint64_t oldSession =
            registerWorker(registry, 1);

        const WorkerReservation first =
            reserveWorker(registry, 501);

        WorkerEntry previous;

        check(
            registry.markDead(
                1, oldSession, previous),
            "BUSY worker disconnection failed"
        );

        check(
            previous.status == WorkerStatus::BUSY &&
            previous.currentRequestId == 501 &&
            previous.currentReservationId ==
            first.reservationId,
            "Previous assignment metadata was lost"
        );

        const WorkerEntry dead =
            getWorker(registry, 1);

        check(
            dead.status == WorkerStatus::DEAD &&
            dead.workerSocket == INVALID_SOCKET &&
            dead.currentRequestId == 0 &&
            dead.currentReservationId == 0,
            "Incorrect DEAD worker metadata"
        );

        checkState(registry, 0, 0, 0);

        check(
            registry.releaseReservation(
                first
            ) == WSAEINVAL,
            "DEAD worker was released"
        );

        const uint64_t newSession =
            registerWorker(registry, 1);

        const WorkerReservation second =
            reserveWorker(registry, 501);

        check(
            second.sessionId == newSession &&
            second.sessionId != oldSession,
            "Replacement session is incorrect"
        );

        check(
            registry.releaseReservation(
                first
            ) == WSAEINVAL,
            "Old session modified replacement worker"
        );

        check(
            !registry.markDead(
                1, oldSession, previous),
            "Old disconnection modified replacement"
        );

        checkState(registry, 1, 0, 0);

        checkResult(
            registry.releaseReservation(second),
            "Replacement worker release failed"
        );

        checkState(registry, 1, 1, 1);

        std::cout
            << "[PASS] BUSY worker disconnection test\n";
    }

    // Tests reserved capacity for BUSY workers.
    void testQueueCapacity()
    {
        WorkerRegistry registry(4, 2);

        registerWorker(registry, 1);

        const uint64_t session2 =
            registerWorker(registry, 2);

        const WorkerReservation first =
            reserveWorker(registry, 601);

        checkState(registry, 2, 1, 1);

        uint64_t rejectedSession = 999;

        check(
            registry.registerWorker(
                3,
                static_cast<SOCKET>(103),
                1000,
                rejectedSession
            ) == WSAENOBUFS,
            "Registration consumed BUSY worker capacity"
        );

        check(
            rejectedSession == 0,
            "Rejected registration returned a session"
        );

        check(
            registry.size() == 2,
            "Rejected registration added a record"
        );

        checkState(registry, 2, 1, 1);

        checkResult(
            registry.releaseReservation(first),
            "BUSY worker could not return to queue"
        );

        checkState(registry, 2, 2, 2);

        const WorkerReservation second =
            reserveWorker(registry, 602);

        check(
            second.workerId == 2,
            "Worker FIFO order is incorrect"
        );

        WorkerEntry previous;

        check(
            registry.markDead(
                2, session2, previous),
            "BUSY worker disconnection failed"
        );

        // A disconnected BUSY worker releases its capacity.
        registerWorker(registry, 3);

        checkState(registry, 2, 2, 2);

        std::cout
            << "[PASS] BUSY worker queue capacity test\n";
    }

    // Contains data for a concurrent reservation operation.
    struct ReservationThreadContext
    {
        WorkerRegistry* registry = nullptr;

        HANDLE startEvent = nullptr;

        uint64_t requestId = 0;

        WorkerReservation reservation;

        int result = WSAEINVAL;
    };

    // Attempts to reserve a worker from a separate thread.
    unsigned __stdcall reservationThread(void* parameter)
    {
        ReservationThreadContext* context =
            static_cast<ReservationThreadContext*>(
                parameter
                );

        if (WaitForSingleObject(
            context->startEvent,
            INFINITE
        ) != WAIT_OBJECT_0)
        {
            context->result = ERROR_INVALID_DATA;

            return 0;
        }

        context->result =
            context->registry->reserveFreeWorker(
                context->requestId,
                context->reservation
            );

        return 0;
    }

    // Tests two concurrent attempts to reserve one worker.
    void testConcurrentReservation()
    {
        WorkerRegistry registry;

        registerWorker(registry, 1);

        HANDLE startEvent =
            CreateEventW(
                nullptr,
                TRUE,
                FALSE,
                nullptr
            );

        check(
            startEvent != nullptr,
            "Start event creation failed"
        );

        ReservationThreadContext first;

        first.registry = &registry;
        first.startEvent = startEvent;
        first.requestId = 701;

        ReservationThreadContext second;

        second.registry = &registry;
        second.startEvent = startEvent;
        second.requestId = 702;

        HANDLE threads[2] =
        {
            reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    reservationThread,
                    &first,
                    0,
                    nullptr
                )
            ),

            reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    reservationThread,
                    &second,
                    0,
                    nullptr
                )
            )
        };

        check(
            threads[0] != nullptr &&
            threads[1] != nullptr,
            "Reservation thread creation failed"
        );

        check(
            SetEvent(startEvent) != 0,
            "Start event signaling failed"
        );

        check(
            WaitForMultipleObjects(
                2,
                threads,
                TRUE,
                5000
            ) == WAIT_OBJECT_0,
            "Reservation threads did not finish"
        );

        CloseHandle(threads[0]);
        CloseHandle(threads[1]);

        CloseHandle(startEvent);

        const bool firstWon =
            first.result == 0 &&
            second.result == WSAEWOULDBLOCK;

        const bool secondWon =
            second.result == 0 &&
            first.result == WSAEWOULDBLOCK;

        check(
            firstWon || secondWon,
            "Worker was not reserved exactly once"
        );

        const WorkerReservation& winner =
            firstWon
            ? first.reservation
            : second.reservation;

        const WorkerEntry worker =
            getWorker(registry, 1);

        check(
            worker.status == WorkerStatus::BUSY &&
            worker.currentRequestId ==
            winner.requestId &&
            worker.currentReservationId ==
            winner.reservationId,
            "Concurrent reservation corrupted worker state"
        );

        checkState(registry, 1, 0, 0);

        checkResult(
            registry.releaseReservation(winner),
            "Concurrent reservation cleanup failed"
        );

        checkState(registry, 1, 1, 1);

        std::cout
            << "       Reservation attempts: 2\n";

        std::cout
            << "       Successful reservations: 1\n";

        std::cout
            << "[PASS] Concurrent worker reservation test\n";
    }
}

// Runs all worker dispatcher reservation tests.
void runWorkerRegistryDispatchTests()
{
    testEmptyReservation();

    testReservationAndRelease();

    testStaleSessionTokens();

    testAllTokensStale();

    testReservationIdentity();

    testBusyWorkerDisconnection();

    testQueueCapacity();

    testConcurrentReservation();

    std::cout
        << "All worker registry dispatch tests passed.\n";
}
