
#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>

#include "WorkerRegistry.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    void check(bool condition, const char* message)
    {
        if (!condition)
        {
            std::cerr
                << "[FAIL] "
                << message << "\n";

            std::abort();
        }
    }

    void checkResult(int result, const char* message)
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
        SOCKET socketHandle)
    {
        uint64_t sessionId = 0;

        checkResult(
            registry.registerWorker(
                workerId,
                socketHandle,
                1000,
                sessionId),
            "Worker registration failed"
        );

        check(
            sessionId != 0,
            "Invalid session identifier"
        );

        return sessionId;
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

    WorkerEntry getWorker(
        WorkerRegistry& registry,
        uint64_t workerId)
    {
        WorkerEntry worker;

        check(
            registry.getWorker(workerId, worker),
            "Worker record not found"
        );

        return worker;
    }

    void expectRejected(
        WorkerRegistry& registry,
        const WorkerReservation& reservation)
    {
        WorkerSendLease lease;

        check(
            registry.acquireSendLease(
                reservation,
                lease
            ) == WSAEINVAL,
            "Invalid reservation acquired a lease"
        );

        check(
            !lease.isActive() &&
            lease.getSocket() == INVALID_SOCKET,
            "Failed acquisition left an active lease"
        );
    }

    // Tests lease initialization and protected socket access.
    void testLeaseLifecycle()
    {
        WorkerRegistry registry;

        const SOCKET workerSocket =
            static_cast<SOCKET>(100);

        registerWorker(
            registry,
            1,
            workerSocket
        );

        const WorkerReservation reservation =
            reserveWorker(registry, 101);

        WorkerSendLease lease;

        check(
            !lease.isActive() &&
            lease.getSocket() == INVALID_SOCKET,
            "Incorrect initial lease state"
        );

        checkResult(
            registry.acquireSendLease(
                reservation,
                lease),
            "Lease acquisition failed"
        );

        check(
            lease.isActive() &&
            lease.getSocket() == workerSocket,
            "Incorrect protected socket"
        );

        check(
            registry.acquireSendLease(
                reservation,
                lease
            ) == WSAEALREADY,
            "Active lease was acquired twice"
        );

        check(
            lease.isActive() &&
            lease.getSocket() == workerSocket,
            "Repeated acquisition modified the lease"
        );

        lease.release();

        check(
            !lease.isActive() &&
            lease.getSocket() == INVALID_SOCKET,
            "Lease release failed"
        );

        lease.release();

        checkResult(
            registry.acquireSendLease(
                reservation,
                lease),
            "Lease reacquisition failed"
        );

        lease.release();

        checkResult(
            registry.releaseReservation(
                reservation),
            "Worker cleanup failed"
        );

        std::cout
            << "[PASS] Worker send lease lifecycle test\n";
    }

    // Tests invalid and stale reservation identifiers.
    void testInvalidLease()
    {
        WorkerRegistry registry;

        WorkerReservation invalid;

        expectRejected(registry, invalid);

        registerWorker(
            registry,
            1,
            static_cast<SOCKET>(100)
        );

        const WorkerReservation reservation =
            reserveWorker(registry, 201);

        invalid = reservation;
        invalid.workerId = 999;

        expectRejected(registry, invalid);

        invalid = reservation;
        ++invalid.sessionId;

        expectRejected(registry, invalid);

        invalid = reservation;
        ++invalid.requestId;

        expectRejected(registry, invalid);

        invalid = reservation;
        ++invalid.reservationId;

        expectRejected(registry, invalid);

        WorkerRegistry invalidRegistry(0);

        expectRejected(
            invalidRegistry,
            reservation
        );

        WorkerSendLease lease;

        checkResult(
            registry.acquireSendLease(
                reservation,
                lease),
            "Invalid acquisition leaked a lock"
        );

        lease.release();

        checkResult(
            registry.releaseReservation(
                reservation),
            "Worker release failed"
        );

        expectRejected(
            registry,
            reservation
        );

        const WorkerReservation second =
            reserveWorker(registry, 201);

        expectRejected(
            registry,
            reservation
        );

        checkResult(
            registry.acquireSendLease(
                second,
                lease),
            "Current reservation was rejected"
        );

        lease.release();

        checkResult(
            registry.releaseReservation(second),
            "Current worker cleanup failed"
        );

        std::cout
            << "[PASS] Invalid and stale send lease test\n";
    }

    // Tests automatic release when a lease leaves scope.
    void testAutomaticRelease()
    {
        WorkerRegistry registry;

        registerWorker(
            registry,
            1,
            static_cast<SOCKET>(100)
        );

        const WorkerReservation reservation =
            reserveWorker(registry, 301);

        {
            WorkerSendLease lease;

            checkResult(
                registry.acquireSendLease(
                    reservation,
                    lease),
                "Scoped lease acquisition failed"
            );

            check(
                lease.isActive(),
                "Scoped lease is inactive"
            );
        }

        checkResult(
            registry.releaseReservation(
                reservation),
            "Automatic lease release failed"
        );

        check(
            registry.getFreeWorkerCount() == 1,
            "Worker did not become free"
        );

        std::cout
            << "[PASS] Automatic send lease release test\n";
    }

    // Tests protection against reused socket values.
    void testSessionReplacement()
    {
        WorkerRegistry registry;

        const SOCKET reusedSocket =
            static_cast<SOCKET>(100);

        const uint64_t oldSession =
            registerWorker(
                registry,
                1,
                reusedSocket
            );

        const WorkerReservation oldReservation =
            reserveWorker(registry, 401);

        WorkerEntry previous;

        check(
            registry.markDead(
                1,
                oldSession,
                previous),
            "Old worker disconnection failed"
        );

        expectRejected(
            registry,
            oldReservation
        );

        const uint64_t newSession =
            registerWorker(
                registry,
                1,
                reusedSocket
            );

        check(
            newSession != oldSession,
            "Worker session identifier was reused"
        );

        const WorkerReservation newReservation =
            reserveWorker(registry, 401);

        expectRejected(
            registry,
            oldReservation
        );

        WorkerSendLease lease;

        checkResult(
            registry.acquireSendLease(
                newReservation,
                lease),
            "Replacement session lease failed"
        );

        check(
            lease.getSocket() == reusedSocket,
            "Replacement socket mismatch"
        );

        lease.release();

        checkResult(
            registry.releaseReservation(
                newReservation),
            "Replacement session cleanup failed"
        );

        std::cout
            << "[PASS] Send lease session replacement test\n";
    }

    // Tests registry access while a lease is active.
    void testIndependentRegistryAccess()
    {
        WorkerRegistry registry;

        const uint64_t session1 =
            registerWorker(
                registry,
                1,
                static_cast<SOCKET>(100)
            );

        const WorkerReservation first =
            reserveWorker(registry, 501);

        WorkerSendLease firstLease;

        checkResult(
            registry.acquireSendLease(
                first,
                firstLease),
            "First lease acquisition failed"
        );

        check(
            registry.updateHeartbeat(
                1,
                session1,
                2000),
            "Heartbeat update failed"
        );

        registerWorker(
            registry,
            2,
            static_cast<SOCKET>(200)
        );

        const WorkerReservation second =
            reserveWorker(registry, 502);

        check(
            second.workerId == 2,
            "Independent worker reservation failed"
        );

        WorkerSendLease secondLease;

        checkResult(
            registry.acquireSendLease(
                second,
                secondLease),
            "Independent worker lease failed"
        );

        check(
            firstLease.isActive() &&
            secondLease.isActive() &&
            firstLease.getSocket() !=
            secondLease.getSocket(),
            "Independent leases are inconsistent"
        );

        secondLease.release();

        checkResult(
            registry.releaseReservation(second),
            "Independent worker release failed"
        );

        firstLease.release();

        checkResult(
            registry.releaseReservation(first),
            "First worker release failed"
        );

        check(
            registry.getFreeWorkerCount() == 2,
            "Independent access corrupted worker count"
        );

        std::cout
            << "[PASS] Independent registry access test\n";
    }

    // Contains data for a concurrent session operation.
    struct SessionThreadContext
    {
        WorkerRegistry* registry = nullptr;

        WorkerReservation reservation;

        HANDLE startedEvent = nullptr;

        bool disconnect = false;

        int result = WSAEINVAL;

        WorkerEntry previous;
    };

    unsigned __stdcall sessionThread(void* parameter)
    {
        SessionThreadContext* context =
            static_cast<SessionThreadContext*>(
                parameter
                );

        if (!SetEvent(context->startedEvent))
        {
            context->result =
                static_cast<int>(GetLastError());

            return 0;
        }

        if (context->disconnect)
        {
            const bool result =
                context->registry->markDead(
                    context->reservation.workerId,
                    context->reservation.sessionId,
                    context->previous
                );

            context->result =
                result ? 0 : WSAEINVAL;
        }
        else
        {
            context->result =
                context->registry->releaseReservation(
                    context->reservation
                );
        }

        return 0;
    }

    // Tests that session invalidation waits for a lease.
    void testProtectedSessionOperation(bool disconnect)
    {
        WorkerRegistry registry;

        const uint64_t sessionId =
            registerWorker(
                registry,
                1,
                static_cast<SOCKET>(100)
            );

        const WorkerReservation reservation =
            reserveWorker(registry, 601);

        WorkerSendLease lease;

        checkResult(
            registry.acquireSendLease(
                reservation,
                lease),
            "Protected lease acquisition failed"
        );

        SessionThreadContext context;

        context.registry = &registry;

        context.reservation = reservation;

        context.disconnect = disconnect;

        context.startedEvent =
            CreateEventW(
                nullptr,
                TRUE,
                FALSE,
                nullptr
            );

        check(
            context.startedEvent != nullptr,
            "Thread event creation failed"
        );

        const uintptr_t threadHandle =
            _beginthreadex(
                nullptr,
                0,
                sessionThread,
                &context,
                0,
                nullptr
            );

        check(
            threadHandle != 0,
            "Session thread creation failed"
        );

        HANDLE thread =
            reinterpret_cast<HANDLE>(threadHandle);

        check(
            WaitForSingleObject(
                context.startedEvent,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Session thread did not start"
        );

        check(
            WaitForSingleObject(
                thread,
                100
            ) == WAIT_TIMEOUT,
            "Session operation ignored an active lease"
        );

        const WorkerEntry busy =
            getWorker(registry, 1);

        check(
            busy.status == WorkerStatus::BUSY &&
            busy.currentReservationId ==
            reservation.reservationId,
            "Protected worker state was modified"
        );

        check(
            registry.updateHeartbeat(
                1,
                sessionId,
                2000),
            "Heartbeat was blocked by protected access"
        );

        check(
            lease.isActive(),
            "Session operation invalidated the lease"
        );

        lease.release();

        check(
            WaitForSingleObject(
                thread,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Session operation did not finish"
        );

        checkResult(
            context.result,
            "Protected session operation failed"
        );

        CloseHandle(thread);

        CloseHandle(context.startedEvent);

        const WorkerEntry finalState =
            getWorker(registry, 1);

        if (disconnect)
        {
            check(
                finalState.status ==
                WorkerStatus::DEAD &&
                finalState.workerSocket ==
                INVALID_SOCKET &&
                finalState.currentRequestId == 0 &&
                finalState.currentReservationId == 0,
                "Incorrect final DEAD state"
            );

            check(
                context.previous.status ==
                WorkerStatus::BUSY &&
                context.previous.currentRequestId ==
                reservation.requestId &&
                context.previous.currentReservationId ==
                reservation.reservationId,
                "Previous assignment state was lost"
            );

            check(
                registry.getActiveWorkerCount() == 0 &&
                registry.getFreeWorkerCount() == 0 &&
                registry.getFreeQueueSize() == 0,
                "Disconnection corrupted worker counts"
            );
        }
        else
        {
            check(
                finalState.status ==
                WorkerStatus::FREE &&
                finalState.currentRequestId == 0 &&
                finalState.currentReservationId == 0,
                "Incorrect final FREE state"
            );

            check(
                registry.getActiveWorkerCount() == 1 &&
                registry.getFreeWorkerCount() == 1 &&
                registry.getFreeQueueSize() == 1,
                "Release corrupted worker counts"
            );
        }

        expectRejected(
            registry,
            reservation
        );

        if (disconnect)
        {
            std::cout
                << "[PASS] Send lease disconnection protection test\n";
        }
        else
        {
            std::cout
                << "[PASS] Send lease reservation release protection test\n";
        }
    }
}

// Runs all worker session protection tests.
void runWorkerRegistrySessionTests()
{
    testLeaseLifecycle();

    testInvalidLease();

    testAutomaticRelease();

    testSessionReplacement();

    testIndependentRegistryAccess();

    testProtectedSessionOperation(true);

    testProtectedSessionOperation(false);

    std::cout
        << "All worker registry session tests passed.\n";
}
