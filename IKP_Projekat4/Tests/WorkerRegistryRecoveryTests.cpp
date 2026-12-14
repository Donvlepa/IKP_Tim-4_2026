#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "WorkerRegistry.h"
#include "RequestRegistry.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr uint32_t HEARTBEAT_TIMEOUT_MS =
        Constants::HEARTBEAT_TIMEOUT_MS;

    constexpr uint8_t REQUEST_DATA[] =
    {
        10, 20, 30, 40, 50
    };

    constexpr uint8_t RESULT_DATA[] =
    {
        1, 2, 3
    };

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

    struct RecoverySystem
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        PriorityScheduler scheduler;
    };

    uint64_t registerWorker(
        RecoverySystem& system,
        uint64_t workerId,
        uint64_t heartbeatTime = 1000)
    {
        uint64_t sessionId = 0;

        checkResult(
            system.workers.registerWorker(
                workerId,
                static_cast<SOCKET>(
                    100 + workerId
                    ),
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

    uint64_t submitRequest(
        RecoverySystem& system,
        uint64_t clientRequestId,
        Priority priority = Priority::HIGH)
    {
        RequestPayload request;

        request.clientRequestId =
            clientRequestId;

        request.priority =
            priority;

        request.data =
            REQUEST_DATA;

        request.dataSize =
            static_cast<uint32_t>(
                sizeof(REQUEST_DATA)
                );

        uint64_t lbRequestId = 0;

        checkResult(
            system.requests.submit(
                static_cast<SOCKET>(500),
                1,
                request,
                lbRequestId),
            "Request submission failed"
        );

        return lbRequestId;
    }

    RegisteredRequestInfo getRequest(
        RecoverySystem& system,
        uint64_t lbRequestId)
    {
        RegisteredRequestInfo request;

        check(
            system.requests.getRequest(
                lbRequestId,
                request),
            "Request metadata unavailable"
        );

        return request;
    }

    WorkerEntry getWorker(
        RecoverySystem& system,
        uint64_t workerId)
    {
        WorkerEntry worker;

        check(
            system.workers.getWorker(
                workerId,
                worker),
            "Worker metadata unavailable"
        );

        return worker;
    }

    struct ActiveAssignment
    {
        WorkerReservation worker;

        RequestAssignment request;
    };

    ActiveAssignment startAssignment(
        RecoverySystem& system,
        uint64_t expectedRequestId)
    {
        RequestReservation reservation;

        checkResult(
            system.requests.reserveNext(
                system.scheduler,
                reservation),
            "Request reservation failed"
        );

        check(
            reservation.lbRequestId ==
            expectedRequestId,
            "Incorrect reserved request"
        );

        ActiveAssignment assignment;

        checkResult(
            system.workers.reserveFreeWorker(
                reservation.lbRequestId,
                assignment.worker),
            "Worker reservation failed"
        );

        WorkerSendLease lease;

        checkResult(
            system.workers.acquireSendLease(
                assignment.worker,
                lease),
            "Worker lease acquisition failed"
        );

        checkResult(
            system.requests.startAssignment(
                reservation.lbRequestId,
                assignment.worker.workerId,
                assignment.request),
            "Assignment startup failed"
        );

        lease.release();

        return assignment;
    }

    ResultPayload makeResult(
        const ActiveAssignment& assignment)
    {
        ResultPayload result;

        result.lbRequestId =
            assignment.request.lbRequestId;

        result.attemptId =
            assignment.request.attemptId;

        result.result =
            RESULT_DATA;

        result.resultSize =
            static_cast<uint32_t>(
                sizeof(RESULT_DATA)
                );

        return result;
    }

    void completeAssignment(
        RecoverySystem& system,
        const ActiveAssignment& assignment)
    {
        WorkerSendLease lease;

        checkResult(
            system.workers.acquireSendLease(
                assignment.worker,
                lease),
            "Completion lease acquisition failed"
        );

        const ResultPayload result =
            makeResult(assignment);

        checkResult(
            system.requests.completeAssignment(
                assignment.worker.workerId,
                result),
            "Request completion failed"
        );

        lease.release();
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

    void checkSignals(
        HANDLE semaphore,
        std::size_t expected)
    {
        check(
            semaphore != nullptr,
            "Semaphore unavailable"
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
                "Missing semaphore signal"
            );
        }

        check(
            WaitForSingleObject(
                semaphore,
                0
            ) == WAIT_TIMEOUT,
            "Unexpected semaphore signal"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    static_cast<LONG>(expected),
                    nullptr
                ) != FALSE,
                "Semaphore restoration failed"
            );
        }
    }

    void checkDeadWorker(
        RecoverySystem& system,
        uint64_t workerId,
        uint64_t sessionId)
    {
        const WorkerEntry worker =
            getWorker(
                system,
                workerId
            );

        check(
            worker.status == WorkerStatus::DEAD &&

            worker.sessionId == sessionId &&

            worker.workerSocket == INVALID_SOCKET &&

            worker.currentRequestId == 0 &&

            worker.currentReservationId == 0,
            "Incorrect invalidated worker state"
        );
    }

    void checkHealthy(
        RecoverySystem& system)
    {
        checkResult(
            system.requests.getFatalError(),
            "Request registry failure"
        );

        checkResult(
            system.workers.getFatalError(),
            "Worker registry failure"
        );
    }

    void testFreeWorkerRecovery()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        WorkerFailureResult result;

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                sessionId,
                result),
            "Free worker recovery failed"
        );

        check(
            result.invalidated &&

            !result.requestRequeued &&

            result.attemptId == 0 &&

            result.previousState.status ==
            WorkerStatus::FREE,

            "Incorrect free worker recovery outcome"
        );

        checkDeadWorker(
            system,
            7,
            sessionId
        );

        check(
            system.workers.getActiveWorkerCount() == 0 &&

            system.workers.getFreeWorkerCount() == 0 &&

            system.workers.getFreeQueueSize() == 1 &&

            system.requests.size() == 0,
            "Incorrect free worker recovery counters"
        );

        checkSignals(
            system.workers.getFreeWorkersSemaphore(),
            1
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            0
        );

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                sessionId,
                result),
            "Duplicate free worker recovery failed"
        );

        check(
            !result.invalidated &&
            !result.requestRequeued,
            "Worker was invalidated twice"
        );

        checkHealthy(system);

        std::cout
            << "[PASS] Free worker failure recovery test\n";
    }

    void testBusyWorkerRequeue()
    {
        RecoverySystem system;

        const uint64_t oldSession =
            registerWorker(
                system,
                7
            );

        registerWorker(
            system,
            8
        );

        const uint64_t firstId =
            submitRequest(
                system,
                101,
                Priority::MEDIUM
            );

        const ActiveAssignment first =
            startAssignment(
                system,
                firstId
            );

        check(
            first.worker.workerId == 7 &&
            first.request.attemptId == 1,
            "Incorrect first assignment"
        );

        const uint64_t waitingId =
            submitRequest(
                system,
                102,
                Priority::MEDIUM
            );

        // The result must be preserved even if the user
        // disconnects before processing finishes.
        check(
            system.requests.markUserDisconnected(1) == 2,
            "User session invalidation failed"
        );

        WorkerFailureResult recovery;

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                oldSession,
                recovery),
            "Busy worker recovery failed"
        );

        check(
            recovery.invalidated &&

            recovery.requestRequeued &&

            recovery.attemptId == 1 &&

            recovery.previousState.currentRequestId ==
            firstId &&

            recovery.previousState.currentReservationId ==
            first.worker.reservationId,
            "Incorrect busy worker recovery result"
        );

        checkDeadWorker(
            system,
            7,
            oldSession
        );

        const RegisteredRequestInfo queued =
            getRequest(
                system,
                firstId
            );

        check(
            queued.status == RequestStatus::QUEUED &&

            queued.assignedWorkerId == 0 &&

            queued.attemptId == 1 &&

            queued.priority == Priority::MEDIUM &&

            queued.clientRequestId == 101 &&

            queued.userSessionId == 1 &&

            queued.dataSize == sizeof(REQUEST_DATA) &&

            !queued.userConnected &&

            !queued.responseSent,
            "Recovered request metadata was corrupted"
        );

        uint8_t copied[
            sizeof(REQUEST_DATA)
        ] = {};

            uint32_t bytesCopied = 0;

            check(
                system.requests.copyRequestData(
                    firstId,
                    copied,
                    sizeof(copied),
                    bytesCopied),
                "Recovered request data unavailable"
            );

            check(
                bytesCopied == sizeof(REQUEST_DATA) &&

                std::memcmp(
                    copied,
                    REQUEST_DATA,
                    sizeof(REQUEST_DATA)
                ) == 0,
                "Recovered request data was corrupted"
            );

            uint64_t head = 0;

            check(
                system.requests.peekNext(
                    Priority::MEDIUM,
                    head
                ) &&

                head == firstId &&

                system.requests.getQueueSize(
                    Priority::MEDIUM
                ) == 2,
                "Recovered request was not inserted at the front"
            );

            checkSignals(
                system.requests.getRequestsSemaphore(),
                2
            );

            // A repeated failure event must not duplicate the request.
            checkResult(
                system.workers.recoverDisconnectedWorker(
                    system.requests,
                    7,
                    oldSession,
                    recovery),
                "Duplicate recovery failed"
            );

            check(
                !recovery.invalidated &&
                !recovery.requestRequeued,

                "Duplicate failure recovered the same request"
            );

            checkSignals(
                system.requests.getRequestsSemaphore(),
                2
            );

            const ResultPayload staleResult =
                makeResult(first);

            check(
                system.requests.completeAssignment(
                    7,
                    staleResult
                ) == WSAEINVAL,
                "Queued request accepted a stale result"
            );

            const ActiveAssignment second =
                startAssignment(
                    system,
                    firstId
                );

            check(
                second.worker.workerId == 8 &&

                second.request.lbRequestId == firstId &&

                second.request.attemptId == 2,
                "Incorrect recovered assignment"
            );

            check(
                system.requests.completeAssignment(
                    7,
                    staleResult
                ) == WSAEINVAL,
                "Reassigned request accepted a stale result"
            );

            completeAssignment(
                system,
                second
            );

            checkResult(
                system.workers.releaseReservation(
                    second.worker),
                "Recovered worker release failed"
            );

            const RegisteredRequestInfo completed =
                getRequest(
                    system,
                    firstId
                );

            check(
                completed.status ==
                RequestStatus::COMPLETED &&

                completed.assignedWorkerId == 8 &&

                completed.attemptId == 2 &&

                !completed.userConnected &&

                !completed.responseSent,
                "Incorrect recovered request completion state"
            );

            check(
                system.requests.peekNext(
                    Priority::MEDIUM,
                    head
                ) &&

                head == waitingId &&

                system.requests.getQueueSize(
                    Priority::MEDIUM
                ) == 1,
                "Recovery affected the waiting request"
            );

            check(
                system.requests.getResponseQueueSize() == 1,
                "Incorrect recovered response queue size"
            );

            checkSignals(
                system.requests.getRequestsSemaphore(),
                1
            );

            checkSignals(
                system.requests.getResponsesSemaphore(),
                1
            );

            checkSignals(
                system.workers.getFreeWorkersSemaphore(),
                1
            );

            checkHealthy(system);

            std::cout
                << "       Failed worker: 7\n"
                << "       Recovery worker: 8\n"
                << "       Original attempt: 1\n"
                << "       Recovered attempt: 2\n"
                << "       Recovered queue position: FRONT\n";

            std::cout
                << "[PASS] Busy worker request recovery and reassignment test\n";
    }

    void testReservedRequestRecovery()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        const uint64_t requestId =
            submitRequest(
                system,
                101
            );

        RequestReservation requestReservation;

        checkResult(
            system.requests.reserveNext(
                system.scheduler,
                requestReservation),
            "Request reservation failed"
        );

        WorkerReservation workerReservation;

        checkResult(
            system.workers.reserveFreeWorker(
                requestId,
                workerReservation),
            "Worker reservation failed"
        );

        // The worker is BUSY, but TD has not started
        // the request assignment yet.
        WorkerFailureResult recovery;

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                sessionId,
                recovery),
            "Reserved worker recovery failed"
        );

        check(
            recovery.invalidated &&

            !recovery.requestRequeued &&

            recovery.attemptId == 0,
            "Unstarted assignment was requeued twice"
        );

        const RegisteredRequestInfo request =
            getRequest(
                system,
                requestId
            );

        check(
            request.status == RequestStatus::QUEUED &&

            request.attemptId == 0 &&

            request.assignedWorkerId == 0 &&

            system.requests.getQueueSize(
                Priority::HIGH
            ) == 1,
            "Unstarted request was corrupted"
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            0
        );

        WorkerSendLease lease;

        check(
            system.workers.acquireSendLease(
                workerReservation,
                lease
            ) == WSAEINVAL,
            "Invalidated worker acquired a lease"
        );

        // TD still owns the pending request reservation.
        checkResult(
            system.requests.cancelReservation(
                requestReservation.lbRequestId),
            "Pending request cancellation failed"
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            1
        );

        checkHealthy(system);

        std::cout
            << "[PASS] Unstarted assignment recovery test\n";
    }

    void testAlreadyRolledBackAssignment()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        const uint64_t requestId =
            submitRequest(
                system,
                101
            );

        const ActiveAssignment assignment =
            startAssignment(
                system,
                requestId
            );

        // Simulate TD rolling back a failed ASSIGN send
        // before invalidating the worker session.
        WorkerSendLease lease;

        checkResult(
            system.workers.acquireSendLease(
                assignment.worker,
                lease),
            "Rollback lease acquisition failed"
        );

        checkResult(
            system.requests.requeueAssignment(
                requestId,
                7,
                assignment.request.attemptId),
            "Assignment rollback failed"
        );

        lease.release();

        WorkerFailureResult recovery;

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                sessionId,
                recovery),
            "Rolled back assignment recovery failed"
        );

        check(
            recovery.invalidated &&

            !recovery.requestRequeued &&

            system.requests.getQueueSize(
                Priority::HIGH
            ) == 1,

            "Rolled back assignment was duplicated"
        );

        const RegisteredRequestInfo request =
            getRequest(
                system,
                requestId
            );

        check(
            request.status == RequestStatus::QUEUED &&

            request.attemptId == 1 &&

            request.assignedWorkerId == 0,
            "Rolled back assignment metadata was corrupted"
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            1
        );

        checkHealthy(system);

        std::cout
            << "[PASS] Previously rolled back assignment protection test\n";
    }

    void testCompletedRequestProtection()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        const uint64_t requestId =
            submitRequest(
                system,
                101
            );

        const ActiveAssignment assignment =
            startAssignment(
                system,
                requestId
            );

        completeAssignment(
            system,
            assignment
        );

        // The result is committed, but the worker
        // reservation has not been released yet.
        WorkerFailureResult recovery;

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                sessionId,
                recovery),
            "Completed assignment recovery failed"
        );

        check(
            recovery.invalidated &&

            !recovery.requestRequeued &&

            recovery.previousState.status ==
            WorkerStatus::BUSY,
            "Completed assignment was recovered again"
        );

        const RegisteredRequestInfo request =
            getRequest(
                system,
                requestId
            );

        check(
            request.status ==
            RequestStatus::COMPLETED &&

            request.attemptId == 1 &&

            request.assignedWorkerId == 7 &&

            !request.responseSent &&

            system.requests.getQueueSize(
                Priority::HIGH
            ) == 0 &&

            system.requests.getResponseQueueSize() == 1,
            "Completed request state was changed"
        );

        uint8_t copied[
            sizeof(RESULT_DATA)
        ] = {};

            uint32_t bytesCopied = 0;

            check(
                system.requests.copyResultData(
                    requestId,
                    copied,
                    sizeof(copied),
                    bytesCopied),
                "Completed result was lost"
            );

            check(
                bytesCopied == sizeof(RESULT_DATA) &&

                std::memcmp(
                    copied,
                    RESULT_DATA,
                    sizeof(RESULT_DATA)
                ) == 0,
                "Completed result was corrupted"
            );

            checkSignals(
                system.requests.getRequestsSemaphore(),
                0
            );

            checkSignals(
                system.requests.getResponsesSemaphore(),
                1
            );

            check(
                system.workers.releaseReservation(
                    assignment.worker
                ) == WSAEINVAL,
                "Dead worker reservation was released"
            );

            checkHealthy(system);

            std::cout
                << "[PASS] Completed request failure protection test\n";
    }

    void testTimeoutRecoveryAndReconnect()
    {
        RecoverySystem system;

        const uint64_t oldSession =
            registerWorker(
                system,
                7
            );

        const uint64_t requestId =
            submitRequest(
                system,
                101,
                Priority::LOW
            );

        const ActiveAssignment first =
            startAssignment(
                system,
                requestId
            );

        const WorkerHeartbeatTimeout oldCandidate =
            makeCandidate(
                7,
                oldSession,
                1000
            );

        WorkerFailureResult recovery;

        checkResult(
            system.workers.recoverExpiredWorker(
                system.requests,
                oldCandidate,
                1000 + HEARTBEAT_TIMEOUT_MS - 1,
                HEARTBEAT_TIMEOUT_MS,
                recovery),
            "Early timeout recovery failed"
        );

        check(
            !recovery.invalidated &&
            !recovery.requestRequeued,
            "Worker expired too early"
        );

        check(
            system.workers.updateHeartbeat(
                7,
                oldSession,
                4100),
            "Heartbeat refresh failed"
        );

        checkResult(
            system.workers.recoverExpiredWorker(
                system.requests,
                oldCandidate,
                7100,
                HEARTBEAT_TIMEOUT_MS,
                recovery),
            "Stale candidate recovery failed"
        );

        check(
            !recovery.invalidated &&

            getRequest(
                system,
                requestId
            ).status == RequestStatus::IN_PROGRESS,
            "Refreshed heartbeat did not protect assignment"
        );

        const WorkerHeartbeatTimeout currentCandidate =
            makeCandidate(
                7,
                oldSession,
                4100
            );

        checkResult(
            system.workers.recoverExpiredWorker(
                system.requests,
                currentCandidate,
                4100 + HEARTBEAT_TIMEOUT_MS,
                HEARTBEAT_TIMEOUT_MS,
                recovery),
            "Timeout assignment recovery failed"
        );

        check(
            recovery.invalidated &&

            recovery.requestRequeued &&

            recovery.attemptId == 1,
            "Expired BUSY request was not recovered"
        );

        const uint64_t newSession =
            registerWorker(
                system,
                7,
                8000
            );

        check(
            newSession != oldSession,
            "Worker session identity was reused"
        );

        const ActiveAssignment second =
            startAssignment(
                system,
                requestId
            );

        check(
            second.worker.sessionId == newSession &&

            second.worker.workerId == 7 &&

            second.request.attemptId == 2,
            "Incorrect reconnected worker assignment"
        );

        checkResult(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                oldSession,
                recovery),
            "Stale disconnection recovery failed"
        );

        check(
            !recovery.invalidated &&
            !recovery.requestRequeued,
            "Old disconnection affected a new session"
        );

        checkResult(
            system.workers.recoverExpiredWorker(
                system.requests,
                currentCandidate,
                12000,
                HEARTBEAT_TIMEOUT_MS,
                recovery),
            "Stale timeout recovery failed"
        );

        check(
            !recovery.invalidated &&

            getWorker(
                system,
                7
            ).status == WorkerStatus::BUSY,
            "Old timeout affected a new session"
        );

        const ResultPayload stale =
            makeResult(first);

        // The worker ID is identical, but the attempt differs.
        check(
            system.requests.completeAssignment(
                7,
                stale
            ) == WSAEINVAL,
            "New attempt accepted an old result"
        );

        completeAssignment(
            system,
            second
        );

        checkResult(
            system.workers.releaseReservation(
                second.worker),
            "Reconnected worker release failed"
        );

        check(
            system.requests.getResponseQueueSize() == 1 &&

            system.workers.getFreeWorkerCount() == 1,
            "Incorrect reconnect recovery state"
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            0
        );

        checkSignals(
            system.requests.getResponsesSemaphore(),
            1
        );

        checkSignals(
            system.workers.getFreeWorkersSemaphore(),
            1
        );

        checkHealthy(system);

        std::cout
            << "       Old session: "
            << oldSession << "\n"

            << "       New session: "
            << newSession << "\n"

            << "       Recovered attempt: 2\n";

        std::cout
            << "[PASS] Timeout recovery and reconnected worker protection test\n";
    }

    struct RecoveryContext
    {
        RecoverySystem* system = nullptr;

        WorkerHeartbeatTimeout candidate;

        bool timeout = false;

        HANDLE startEvent = nullptr;

        WorkerFailureResult result;

        int error = 0;
    };

    unsigned __stdcall recoveryThread(
        void* parameter)
    {
        RecoveryContext* context =
            static_cast<RecoveryContext*>(
                parameter
                );

        if (WaitForSingleObject(
            context->startEvent,
            INFINITE
        ) != WAIT_OBJECT_0)
        {
            context->error =
                ERROR_INVALID_DATA;

            return 1;
        }

        if (context->timeout)
        {
            context->error =
                context->system->workers.recoverExpiredWorker(
                    context->system->requests,
                    context->candidate,
                    1000 + HEARTBEAT_TIMEOUT_MS,
                    HEARTBEAT_TIMEOUT_MS,
                    context->result
                );
        }
        else
        {
            context->error =
                context->system->workers.recoverDisconnectedWorker(
                    context->system->requests,
                    context->candidate.workerId,
                    context->candidate.sessionId,
                    context->result
                );
        }

        return context->error == 0
            ? 0
            : 1;
    }

    void testConcurrentFailureRecovery()
    {
        constexpr uint32_t ITERATIONS = 32;

        for (uint32_t i = 0;
            i < ITERATIONS;
            ++i)
        {
            RecoverySystem system;

            const uint64_t sessionId =
                registerWorker(
                    system,
                    7
                );

            const uint64_t requestId =
                submitRequest(
                    system,
                    101
                );

            startAssignment(
                system,
                requestId
            );

            HANDLE startEvent =
                CreateEventW(
                    nullptr,
                    TRUE,
                    FALSE,
                    nullptr
                );

            check(
                startEvent != nullptr,
                "Recovery event creation failed"
            );

            RecoveryContext contexts[2];

            HANDLE threads[2] = {};

            for (std::size_t index = 0;
                index < 2;
                ++index)
            {
                contexts[index].system =
                    &system;

                contexts[index].candidate =
                    makeCandidate(
                        7,
                        sessionId,
                        1000
                    );

                contexts[index].timeout =
                    index == 0;

                contexts[index].startEvent =
                    startEvent;

                threads[index] =
                    reinterpret_cast<HANDLE>(
                        _beginthreadex(
                            nullptr,
                            0,
                            recoveryThread,
                            &contexts[index],
                            0,
                            nullptr
                        )
                        );

                check(
                    threads[index] != nullptr,
                    "Recovery thread creation failed"
                );
            }

            check(
                SetEvent(startEvent) != FALSE,
                "Recovery start signal failed"
            );

            check(
                WaitForMultipleObjects(
                    2,
                    threads,
                    TRUE,
                    TEST_TIMEOUT_MS
                ) == WAIT_OBJECT_0,
                "Concurrent recovery timed out"
            );

            CloseHandle(threads[0]);
            CloseHandle(threads[1]);
            CloseHandle(startEvent);

            checkResult(
                contexts[0].error,
                "Timeout recovery failed"
            );

            checkResult(
                contexts[1].error,
                "Disconnection recovery failed"
            );

            check(
                contexts[0].result.invalidated !=
                contexts[1].result.invalidated &&

                contexts[0].result.requestRequeued !=
                contexts[1].result.requestRequeued,

                "Concurrent failure produced duplicate recovery"
            );

            check(
                getRequest(
                    system,
                    requestId
                ).status == RequestStatus::QUEUED &&

                system.requests.getQueueSize(
                    Priority::HIGH
                ) == 1,
                "Concurrent recovery duplicated the request"
            );

            checkDeadWorker(
                system,
                7,
                sessionId
            );

            checkSignals(
                system.requests.getRequestsSemaphore(),
                1
            );

            checkHealthy(system);
        }

        std::cout
            << "       Concurrent recovery iterations: "
            << ITERATIONS << "\n";

        std::cout
            << "[PASS] Concurrent timeout and disconnection recovery test\n";
    }

    void testRecoveryDuringActiveLease()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        const uint64_t requestId =
            submitRequest(
                system,
                101
            );

        const ActiveAssignment assignment =
            startAssignment(
                system,
                requestId
            );

        WorkerSendLease lease;

        checkResult(
            system.workers.acquireSendLease(
                assignment.worker,
                lease),
            "Active completion lease acquisition failed"
        );

        RecoveryContext context;

        context.system =
            &system;

        context.candidate =
            makeCandidate(
                7,
                sessionId,
                1000
            );

        context.timeout =
            true;

        context.startEvent =
            CreateEventW(
                nullptr,
                TRUE,
                TRUE,
                nullptr
            );

        check(
            context.startEvent != nullptr,
            "Recovery event creation failed"
        );

        HANDLE thread =
            reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    recoveryThread,
                    &context,
                    0,
                    nullptr
                )
                );

        check(
            thread != nullptr,
            "Recovery thread creation failed"
        );

        check(
            WaitForSingleObject(
                thread,
                50
            ) == WAIT_TIMEOUT,
            "Recovery bypassed the active worker lease"
        );

        const ResultPayload result =
            makeResult(assignment);

        checkResult(
            system.requests.completeAssignment(
                7,
                result),
            "Protected result completion failed"
        );

        lease.release();

        check(
            WaitForSingleObject(
                thread,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Recovery thread join failed"
        );

        CloseHandle(thread);

        CloseHandle(context.startEvent);

        checkResult(
            context.error,
            "Recovery after completion failed"
        );

        check(
            context.result.invalidated &&

            !context.result.requestRequeued &&

            getRequest(
                system,
                requestId
            ).status == RequestStatus::COMPLETED &&

            system.requests.getResponseQueueSize() == 1,
            "Recovery overwrote a protected completed result"
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            0
        );

        checkSignals(
            system.requests.getResponsesSemaphore(),
            1
        );

        checkHealthy(system);

        std::cout
            << "[PASS] Active RESULT lease recovery synchronization test\n";
    }

    void testInvalidRecoveryConfiguration()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        WorkerFailureResult recovery;

        check(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                0,
                sessionId,
                recovery
            ) == WSAEINVAL,
            "Invalid worker identity accepted"
        );

        check(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                0,
                recovery
            ) == WSAEINVAL,
            "Invalid session identity accepted"
        );

        const WorkerHeartbeatTimeout candidate =
            makeCandidate(
                7,
                sessionId,
                1000
            );

        check(
            system.workers.recoverExpiredWorker(
                system.requests,
                candidate,
                4000,
                0,
                recovery
            ) == WSAEINVAL,
            "Zero recovery timeout accepted"
        );

        check(
            system.workers.recoverExpiredWorker(
                system.requests,
                candidate,
                4000,
                INFINITE,
                recovery
            ) == WSAEINVAL,
            "Infinite recovery timeout accepted"
        );

        check(
            !recovery.invalidated &&

            system.workers.getActiveWorkerCount() == 1 &&

            system.workers.getFreeWorkerCount() == 1,
            "Invalid recovery changed worker state"
        );

        checkHealthy(system);

        std::cout
            << "[PASS] Invalid failure recovery configuration test\n";
    }

    void testMissingAssignmentFailure()
    {
        RecoverySystem system;

        const uint64_t sessionId =
            registerWorker(
                system,
                7
            );

        WorkerReservation reservation;

        // Inject an inconsistent BUSY worker record.
        checkResult(
            system.workers.reserveFreeWorker(
                999,
                reservation),
            "Fault injection failed"
        );

        WorkerFailureResult recovery;

        check(
            system.workers.recoverDisconnectedWorker(
                system.requests,
                7,
                sessionId,
                recovery
            ) == ERROR_INVALID_DATA,
            "Missing assignment was not detected"
        );

        check(
            recovery.invalidated &&

            !recovery.requestRequeued &&

            recovery.previousState.currentRequestId == 999 &&

            system.workers.getFatalError() ==
            ERROR_INVALID_DATA,
            "Recovery failure metadata was lost"
        );

        checkDeadWorker(
            system,
            7,
            sessionId
        );

        checkSignals(
            system.requests.getRequestsSemaphore(),
            0
        );

        std::cout
            << "[PASS] Missing assignment recovery failure test\n";
    }
}

// Runs worker failure recovery tests.
void runWorkerRegistryRecoveryTests()
{
    testFreeWorkerRecovery();

    testBusyWorkerRequeue();

    testReservedRequestRecovery();

    testAlreadyRolledBackAssignment();

    testCompletedRequestProtection();

    testTimeoutRecoveryAndReconnect();

    testConcurrentFailureRecovery();

    testRecoveryDuringActiveLease();

    testInvalidRecoveryConfiguration();

    testMissingAssignmentFailure();

    std::cout
        << "All worker registry recovery tests passed.\n";
}