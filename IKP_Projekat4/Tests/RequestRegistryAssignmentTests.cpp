
#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "RequestRegistry.h"
#include "PriorityScheduler.h"
#include "TestSuites.h"

namespace
{
    constexpr SOCKET USER_SOCKET =
        static_cast<SOCKET>(100);

    constexpr uint64_t USER_SESSION = 1;

    constexpr uint64_t WORKER_1 = 7;
    constexpr uint64_t WORKER_2 = 9;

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

    // Submits a synthetic request.
    uint64_t submitRequest(
        RequestRegistry& registry,
        uint64_t clientRequestId,
        Priority priority)
    {
        const uint8_t data[] =
        {
            10, 20, 30
        };

        RequestPayload request;

        request.clientRequestId =
            clientRequestId;

        request.priority = priority;

        request.data = data;

        request.dataSize = sizeof(data);

        uint64_t requestId = 0;

        checkResult(
            registry.submit(
                USER_SOCKET,
                USER_SESSION,
                request,
                requestId),
            "Request submission failed"
        );

        check(
            requestId != 0,
            "Invalid request ID"
        );

        return requestId;
    }

    // Returns a synchronized request record.
    RegisteredRequestInfo getRequest(
        RequestRegistry& registry,
        uint64_t requestId)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(
                requestId,
                information),
            "Request record was not found"
        );

        return information;
    }

    // Reserves the next request.
    RequestReservation reserveRequest(
        RequestRegistry& registry,
        const PriorityScheduler& scheduler)
    {
        RequestReservation reservation;

        checkResult(
            registry.reserveNext(
                scheduler,
                reservation),
            "Request reservation failed"
        );

        return reservation;
    }

    // Starts an assignment for a reserved request.
    RequestAssignment startRequest(
        RequestRegistry& registry,
        const RequestReservation& reservation,
        uint64_t workerId)
    {
        RequestAssignment assignment;

        checkResult(
            registry.startAssignment(
                reservation.lbRequestId,
                workerId,
                assignment),
            "Assignment startup failed"
        );

        return assignment;
    }

    // Checks and restores semaphore signals.
    // Only used when no concurrent operations are active.
    void checkSemaphore(
        RequestRegistry& registry,
        LONG expected)
    {
        HANDLE semaphore =
            registry.getRequestsSemaphore();

        check(
            semaphore != nullptr,
            "Invalid request semaphore"
        );

        for (LONG i = 0; i < expected; ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore, 0
                ) == WAIT_OBJECT_0,
                "Too few semaphore signals"
            );
        }

        check(
            WaitForSingleObject(
                semaphore, 0
            ) == WAIT_TIMEOUT,
            "Too many semaphore signals"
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

    // Tests invalid assignment parameters.
    void testInvalidAssignment()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t requestId =
            submitRequest(
                registry,
                1,
                Priority::HIGH
            );

        RequestAssignment assignment;

        assignment.lbRequestId = 999;

        check(
            registry.startAssignment(
                requestId,
                WORKER_1,
                assignment
            ) == WSAEINVAL,
            "Unreserved request was assigned"
        );

        checkSemaphore(registry, 1);

        const RequestReservation reservation =
            reserveRequest(registry, scheduler);

        check(
            registry.startAssignment(
                requestId,
                0,
                assignment
            ) == WSAEINVAL,
            "Zero worker ID was accepted"
        );

        check(
            registry.startAssignment(
                requestId + 100,
                WORKER_1,
                assignment
            ) == WSAEINVAL,
            "Incorrect request ID was accepted"
        );

        check(
            assignment.lbRequestId == 999,
            "Failed assignment changed output"
        );

        check(
            registry.getQueueSize(
                Priority::HIGH
            ) == 1,
            "Invalid assignment removed a request"
        );

        const RegisteredRequestInfo information =
            getRequest(registry, requestId);

        check(
            information.status ==
            RequestStatus::QUEUED &&
            information.attemptId == 0 &&
            information.assignedWorkerId == 0,
            "Invalid assignment modified metadata"
        );

        checkSemaphore(registry, 0);

        checkResult(
            registry.cancelReservation(
                reservation.lbRequestId),
            "Reservation cleanup failed"
        );

        checkSemaphore(registry, 1);

        std::cout
            << "[PASS] Invalid request assignment test\n";
    }

    // Tests dequeue, assignment metadata and data ownership.
    void testAssignmentMetadata()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t firstId =
            submitRequest(
                registry, 100, Priority::HIGH
            );

        const uint64_t secondId =
            submitRequest(
                registry, 200, Priority::HIGH
            );

        submitRequest(
            registry, 300, Priority::MEDIUM
        );

        submitRequest(
            registry, 400, Priority::LOW
        );

        checkSemaphore(registry, 4);

        const RequestReservation reservation =
            reserveRequest(registry, scheduler);

        check(
            reservation.lbRequestId == firstId,
            "Incorrect FIFO reservation"
        );

        checkSemaphore(registry, 3);

        const RequestAssignment assignment =
            startRequest(
                registry,
                reservation,
                WORKER_1
            );

        check(
            assignment.lbRequestId == firstId &&
            assignment.attemptId == 1 &&
            assignment.workerId == WORKER_1 &&
            assignment.priority == Priority::HIGH,
            "Incorrect assignment metadata"
        );

        const RegisteredRequestInfo information =
            getRequest(registry, firstId);

        check(
            information.status ==
            RequestStatus::IN_PROGRESS &&
            information.attemptId == 1 &&
            information.assignedWorkerId == WORKER_1,
            "Incorrect request state"
        );

        check(
            information.clientRequestId == 100 &&
            information.userSessionId == USER_SESSION &&
            information.userSocket == USER_SOCKET &&
            information.userConnected &&
            !information.responseSent,
            "Assignment modified user metadata"
        );

        check(
            registry.size() == 4,
            "Assignment removed registry data"
        );

        check(
            registry.getQueueSize(
                Priority::HIGH
            ) == 1,
            "Assigned request remained queued"
        );

        uint64_t nextId = 0;

        check(
            registry.peekNext(
                Priority::HIGH, nextId
            ) && nextId == secondId,
            "FIFO order was not preserved"
        );

        // Verify that application data remains available.
        const uint8_t expectedData[] =
        {
            10, 20, 30
        };

        uint8_t copiedData[3] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyRequestData(
                firstId,
                copiedData,
                sizeof(copiedData),
                bytesCopied),
            "Assigned request data was lost"
        );

        check(
            bytesCopied == sizeof(expectedData) &&
            std::memcmp(
                copiedData,
                expectedData,
                sizeof(expectedData)
            ) == 0,
            "Assigned request data was corrupted"
        );

        checkSemaphore(registry, 3);

        check(
            scheduler.getHighCount() == 0 &&
            scheduler.getMediumCount() == 0,
            "Assignment modified scheduler counters"
        );

        check(
            registry.cancelReservation(
                firstId
            ) == WSAEINVAL,
            "Completed reservation remained active"
        );

        const RequestReservation next =
            reserveRequest(registry, scheduler);

        check(
            next.lbRequestId == secondId,
            "Next FIFO request was not reserved"
        );

        checkResult(
            registry.cancelReservation(
                next.lbRequestId),
            "Next reservation cleanup failed"
        );

        checkSemaphore(registry, 3);

        std::cout
            << "[PASS] Request assignment metadata and FIFO test\n";
    }

    // Tests requeue and a new assignment attempt.
    void testRequeueAndRetry()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t firstId =
            submitRequest(
                registry, 1, Priority::MEDIUM
            );

        submitRequest(
            registry, 2, Priority::MEDIUM
        );

        const RequestReservation reservation =
            reserveRequest(registry, scheduler);

        const RequestAssignment first =
            startRequest(
                registry,
                reservation,
                WORKER_1
            );

        check(
            first.lbRequestId == firstId &&
            first.attemptId == 1,
            "Incorrect first attempt"
        );

        checkSemaphore(registry, 1);

        // Simulate user disconnection during processing.
        check(
            registry.markUserDisconnected(
                USER_SESSION
            ) == 2,
            "User disconnection was not registered"
        );

        checkResult(
            registry.requeueAssignment(
                first.lbRequestId,
                first.workerId,
                first.attemptId),
            "Request requeue failed"
        );

        const RegisteredRequestInfo queued =
            getRequest(registry, firstId);

        check(
            queued.status ==
            RequestStatus::QUEUED &&
            queued.attemptId == 1 &&
            queued.assignedWorkerId == 0 &&
            !queued.userConnected &&
            !queued.responseSent,
            "Incorrect requeued request metadata"
        );

        checkSemaphore(registry, 2);

        uint64_t queueHead = 0;

        check(
            registry.peekNext(
                Priority::MEDIUM,
                queueHead
            ) && queueHead == firstId,
            "Requeued request was not placed first"
        );

        const RequestReservation retry =
            reserveRequest(registry, scheduler);

        const RequestAssignment second =
            startRequest(
                registry,
                retry,
                WORKER_2
            );

        check(
            second.lbRequestId == firstId &&
            second.attemptId == 2 &&
            second.workerId == WORKER_2,
            "Incorrect reassignment metadata"
        );

        check(
            registry.size() == 2,
            "Reassignment changed registry size"
        );

        checkSemaphore(registry, 1);

        std::cout
            << "       First attempt: "
            << first.attemptId << "\n";

        std::cout
            << "       Second attempt: "
            << second.attemptId << "\n";

        std::cout
            << "[PASS] Request requeue and retry test\n";
    }

    // Tests rejection of stale and duplicate requeue operations.
    void testStaleRequeueProtection()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t requestId =
            submitRequest(
                registry, 1, Priority::LOW
            );

        const RequestReservation reservation =
            reserveRequest(registry, scheduler);

        const RequestAssignment first =
            startRequest(
                registry,
                reservation,
                WORKER_1
            );

        check(
            registry.requeueAssignment(
                requestId,
                WORKER_2,
                first.attemptId
            ) == WSAEINVAL,
            "Incorrect worker was accepted"
        );

        check(
            registry.requeueAssignment(
                requestId,
                WORKER_1,
                0
            ) == WSAEINVAL,
            "Invalid attempt ID was accepted"
        );

        check(
            registry.requeueAssignment(
                requestId + 100,
                WORKER_1,
                first.attemptId
            ) == WSAEINVAL,
            "Unknown request was accepted"
        );

        checkSemaphore(registry, 0);

        checkResult(
            registry.requeueAssignment(
                requestId,
                WORKER_1,
                first.attemptId),
            "Valid requeue failed"
        );

        check(
            registry.requeueAssignment(
                requestId,
                WORKER_1,
                first.attemptId
            ) == WSAEINVAL,
            "Duplicate requeue was accepted"
        );

        checkSemaphore(registry, 1);

        const RequestReservation retry =
            reserveRequest(registry, scheduler);

        // Reassign to the same worker to verify
        // that attempt validation works independently.
        const RequestAssignment second =
            startRequest(
                registry,
                retry,
                WORKER_1
            );

        check(
            second.attemptId == 2,
            "Attempt ID was not incremented"
        );

        check(
            registry.requeueAssignment(
                requestId,
                WORKER_1,
                first.attemptId
            ) == WSAEINVAL,
            "Stale assignment was requeued"
        );

        checkSemaphore(registry, 0);

        const RegisteredRequestInfo information =
            getRequest(registry, requestId);

        check(
            information.status ==
            RequestStatus::IN_PROGRESS &&
            information.attemptId == 2 &&
            information.assignedWorkerId == WORKER_1,
            "Stale requeue modified active assignment"
        );

        checkResult(
            registry.requeueAssignment(
                requestId,
                WORKER_1,
                second.attemptId),
            "Current assignment requeue failed"
        );

        checkSemaphore(registry, 1);

        std::cout
            << "[PASS] Stale and duplicate requeue protection test\n";
    }

    // Tests queue snapshots during request assignment.
    void testQueueSnapshots()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        submitRequest(
            registry, 1, Priority::HIGH
        );

        const RequestReservation reservation =
            reserveRequest(registry, scheduler);

        check(
            reservation.queuesBefore.hasHigh &&
            !reservation.queuesBefore.hasMedium &&
            !reservation.queuesBefore.hasLow,
            "Incorrect reservation snapshot"
        );

        // Simulate requests arriving after reservation.
        submitRequest(
            registry, 2, Priority::MEDIUM
        );

        submitRequest(
            registry, 3, Priority::LOW
        );

        const RequestAssignment assignment =
            startRequest(
                registry,
                reservation,
                WORKER_1
            );

        check(
            !assignment.queuesAfter.hasHigh &&
            assignment.queuesAfter.hasMedium &&
            assignment.queuesAfter.hasLow,
            "Incorrect assignment snapshot"
        );

        checkSemaphore(registry, 2);

        // Simulate successful ASSIGN delivery.
        check(
            scheduler.commitAssignment(
                reservation.queuesBefore,
                assignment.priority,
                assignment.queuesAfter),
            "Scheduler snapshot commit failed"
        );

        check(
            scheduler.getHighCount() == 0 &&
            scheduler.getMediumCount() == 0,
            "Unexpected scheduling credit"
        );

        std::cout
            << "[PASS] Assignment queue snapshot test\n";
    }

    // Tests a requeue inserted ahead of a reserved request.
    void testRequeueBeforeReservation()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t firstId =
            submitRequest(
                registry, 1, Priority::HIGH
            );

        const uint64_t secondId =
            submitRequest(
                registry, 2, Priority::HIGH
            );

        const RequestReservation firstReservation =
            reserveRequest(registry, scheduler);

        const RequestAssignment first =
            startRequest(
                registry,
                firstReservation,
                WORKER_1
            );

        const RequestReservation secondReservation =
            reserveRequest(registry, scheduler);

        check(
            secondReservation.lbRequestId == secondId,
            "Incorrect second reservation"
        );

        checkSemaphore(registry, 0);

        // Simulate a failed assignment returning to
        // the queue while another request is reserved.
        checkResult(
            registry.requeueAssignment(
                firstId,
                first.workerId,
                first.attemptId),
            "Concurrent-style requeue failed"
        );

        checkSemaphore(registry, 1);

        RequestAssignment blocked;

        blocked.lbRequestId = 999;

        check(
            registry.startAssignment(
                secondId,
                WORKER_2,
                blocked
            ) == WSAEWOULDBLOCK,
            "Assignment ignored the new queue head"
        );

        check(
            blocked.lbRequestId == 999,
            "Blocked assignment changed output"
        );

        const RegisteredRequestInfo pending =
            getRequest(registry, secondId);

        check(
            pending.status ==
            RequestStatus::QUEUED &&
            pending.attemptId == 0 &&
            pending.assignedWorkerId == 0,
            "Blocked assignment modified request"
        );

        checkResult(
            registry.cancelReservation(secondId),
            "Blocked reservation cancellation failed"
        );

        checkSemaphore(registry, 2);

        const RequestReservation retry =
            reserveRequest(registry, scheduler);

        check(
            retry.lbRequestId == firstId,
            "Returned request was not selected first"
        );

        const RequestAssignment reassigned =
            startRequest(
                registry,
                retry,
                WORKER_2
            );

        check(
            reassigned.attemptId == 2,
            "Requeued request has incorrect attempt ID"
        );

        checkSemaphore(registry, 1);

        std::cout
            << "[PASS] Requeue before reservation test\n";
    }

    // Tests a full hierarchical cycle using actual queues.
    void testCompleteSchedulingCycle()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        uint64_t highIds[30] = {};
        uint64_t mediumIds[5] = {};

        uint64_t clientId = 1;

        for (int i = 0; i < 30; ++i)
        {
            highIds[i] =
                submitRequest(
                    registry,
                    clientId++,
                    Priority::HIGH
                );
        }

        for (int i = 0; i < 5; ++i)
        {
            mediumIds[i] =
                submitRequest(
                    registry,
                    clientId++,
                    Priority::MEDIUM
                );
        }

        const uint64_t lowId =
            submitRequest(
                registry,
                clientId++,
                Priority::LOW
            );

        int high = 0;
        int medium = 0;
        int low = 0;

        checkSemaphore(registry, 36);

        for (int i = 1; i <= 36; ++i)
        {
            const RequestReservation reservation =
                reserveRequest(registry, scheduler);

            const RequestAssignment assignment =
                startRequest(
                    registry,
                    reservation,
                    static_cast<uint64_t>(i)
                );

            const Priority expected =
                i == 36
                ? Priority::LOW
                : (i % 6 == 0
                    ? Priority::MEDIUM
                    : Priority::HIGH);

            check(
                assignment.priority == expected,
                "Incorrect scheduling sequence"
            );

            check(
                assignment.attemptId == 1,
                "Incorrect initial attempt ID"
            );

            switch (assignment.priority)
            {
            case Priority::HIGH:
                check(
                    high < 30 &&
                    assignment.lbRequestId ==
                    highIds[high],
                    "HIGH FIFO order was broken"
                );

                ++high;
                break;

            case Priority::MEDIUM:
                check(
                    medium < 5 &&
                    assignment.lbRequestId ==
                    mediumIds[medium],
                    "MEDIUM FIFO order was broken"
                );

                ++medium;
                break;

            case Priority::LOW:
                check(
                    assignment.lbRequestId == lowId,
                    "Incorrect LOW request"
                );

                ++low;
                break;
            }

            // Simulate successful network delivery.
            check(
                scheduler.commitAssignment(
                    reservation.queuesBefore,
                    assignment.priority,
                    assignment.queuesAfter),
                "Scheduler commit failed"
            );

            checkSemaphore(registry, 36 - i);
        }

        check(
            high == 30 &&
            medium == 5 &&
            low == 1,
            "Incorrect scheduling distribution"
        );

        check(
            registry.getQueueSize(
                Priority::HIGH
            ) == 0 &&
            registry.getQueueSize(
                Priority::MEDIUM
            ) == 0 &&
            registry.getQueueSize(
                Priority::LOW
            ) == 0,
            "Priority queues were not drained"
        );

        check(
            registry.size() == 36,
            "Assigned requests were lost"
        );

        check(
            scheduler.getHighCount() == 0 &&
            scheduler.getMediumCount() == 0,
            "Scheduler counters were not reset"
        );

        RequestReservation empty;

        check(
            registry.reserveNext(
                scheduler, empty, 0
            ) == WSAEWOULDBLOCK,
            "Empty queues accepted a reservation"
        );

        std::cout
            << "       HIGH: " << high
            << " | MEDIUM: " << medium
            << " | LOW: " << low << "\n";

        std::cout
            << "       Remaining semaphore signals: 0\n";

        std::cout
            << "[PASS] Complete request scheduling cycle test\n";
    }
}

// Runs all request assignment tests.
void runRequestRegistryAssignmentTests()
{
    testInvalidAssignment();

    testAssignmentMetadata();

    testRequeueAndRetry();

    testStaleRequeueProtection();

    testQueueSnapshots();

    testRequeueBeforeReservation();

    testCompleteSchedulingCycle();

    std::cout
        << "All request registry assignment tests passed.\n";
}
