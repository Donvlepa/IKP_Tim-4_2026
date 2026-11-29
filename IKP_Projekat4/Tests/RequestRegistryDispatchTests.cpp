
#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>

#include "RequestRegistry.h"
#include "PriorityScheduler.h"
#include "TestSuites.h"

namespace
{
    constexpr SOCKET USER_SOCKET =
        static_cast<SOCKET>(100);

    constexpr uint64_t USER_SESSION = 1;

    constexpr PriorityQueueState ALL
    {
        true, true, true
    };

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
            "Invalid generated request ID"
        );

        return requestId;
    }

    // Checks the semaphore count while no threads are active.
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

        // Restore all signals consumed by this test.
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

    // Verifies that reservation does not modify request metadata.
    void checkQueuedRequest(
        RequestRegistry& registry,
        uint64_t requestId)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(
                requestId,
                information),
            "Reserved request was not found"
        );

        check(
            information.status ==
            RequestStatus::QUEUED,
            "Reservation changed request status"
        );

        check(
            information.attemptId == 0,
            "Reservation changed attempt ID"
        );

        check(
            information.assignedWorkerId == 0,
            "Reservation assigned a worker"
        );
    }

    // Tests empty and invalid registries.
    void testEmptyReservation()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        RequestReservation reservation;

        reservation.lbRequestId = 999;

        check(
            registry.reserveNext(
                scheduler,
                reservation,
                0
            ) == WSAEWOULDBLOCK,
            "Empty reservation did not time out"
        );

        check(
            reservation.lbRequestId == 999,
            "Failed reservation changed output"
        );

        checkSemaphore(registry, 0);

        RequestRegistry invalidRegistry(0);

        check(
            invalidRegistry.reserveNext(
                scheduler,
                reservation,
                0
            ) == WSAEINVAL,
            "Invalid registry accepted reservation"
        );

        std::cout
            << "[PASS] Empty reservation test\n";
    }

    // Tests selection and reservation of a FIFO queue head.
    void testRequestReservation()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t firstHigh =
            submitRequest(
                registry, 1, Priority::HIGH
            );

        submitRequest(
            registry, 2, Priority::HIGH
        );

        submitRequest(
            registry, 3, Priority::MEDIUM
        );

        submitRequest(
            registry, 4, Priority::LOW
        );

        checkSemaphore(registry, 4);

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(
                scheduler, reservation),
            "Request reservation failed"
        );

        check(
            reservation.lbRequestId ==
            firstHigh,
            "Incorrect request reserved"
        );

        check(
            reservation.priority ==
            Priority::HIGH,
            "Incorrect reserved priority"
        );

        check(
            reservation.queuesBefore.hasHigh &&
            reservation.queuesBefore.hasMedium &&
            reservation.queuesBefore.hasLow,
            "Incorrect priority queue snapshot"
        );

        check(
            registry.getQueueSize(
                Priority::HIGH
            ) == 2,
            "Reservation removed a queue item"
        );

        check(
            registry.size() == 4,
            "Reservation changed registry size"
        );

        checkQueuedRequest(
            registry,
            firstHigh
        );

        checkSemaphore(registry, 3);

        check(
            scheduler.getHighCount() == 0 &&
            scheduler.getMediumCount() == 0,
            "Reservation changed scheduler counters"
        );

        checkResult(
            registry.cancelReservation(firstHigh),
            "Reservation cancellation failed"
        );

        checkSemaphore(registry, 4);

        std::cout
            << "[PASS] Request reservation test\n";
    }

    // Tests protection against repeated reservations.
    void testDuplicateReservation()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t requestId =
            submitRequest(
                registry, 1, Priority::HIGH
            );

        submitRequest(
            registry, 2, Priority::LOW
        );

        RequestReservation first;

        checkResult(
            registry.reserveNext(
                scheduler, first),
            "First reservation failed"
        );

        RequestReservation second;

        second.lbRequestId = 999;

        check(
            registry.reserveNext(
                scheduler, second
            ) == WSAEALREADY,
            "Duplicate reservation was accepted"
        );

        check(
            second.lbRequestId == 999,
            "Duplicate reservation changed output"
        );

        checkSemaphore(registry, 1);

        check(
            registry.cancelReservation(
                requestId + 100
            ) == WSAEINVAL,
            "Incorrect reservation ID was accepted"
        );

        checkSemaphore(registry, 1);

        checkResult(
            registry.cancelReservation(requestId),
            "Valid reservation cancellation failed"
        );

        check(
            registry.cancelReservation(
                requestId
            ) == WSAEINVAL,
            "Reservation was cancelled twice"
        );

        checkSemaphore(registry, 2);

        std::cout
            << "[PASS] Duplicate reservation protection test\n";
    }

    // Tests cancellation and preservation of FIFO order.
    void testCancellationAndRetry()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t firstId =
            submitRequest(
                registry, 1, Priority::HIGH
            );

        submitRequest(
            registry, 2, Priority::HIGH
        );

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(
                scheduler, reservation),
            "Initial reservation failed"
        );

        check(
            reservation.lbRequestId == firstId,
            "Incorrect initial reservation"
        );

        checkSemaphore(registry, 1);

        // Simulate a new request arriving during reservation.
        submitRequest(
            registry, 3, Priority::HIGH
        );

        checkSemaphore(registry, 2);

        checkResult(
            registry.cancelReservation(firstId),
            "Cancellation failed"
        );

        checkSemaphore(registry, 3);

        checkResult(
            registry.reserveNext(
                scheduler, reservation),
            "Repeated reservation failed"
        );

        check(
            reservation.lbRequestId == firstId,
            "Cancellation changed FIFO order"
        );

        checkResult(
            registry.cancelReservation(firstId),
            "Repeated cancellation failed"
        );

        checkSemaphore(registry, 3);

        check(
            registry.getQueueSize(
                Priority::HIGH
            ) == 3,
            "Cancellation lost queue items"
        );

        std::cout
            << "[PASS] Reservation cancellation and retry test\n";
    }

    // Tests integration with hierarchical priority scheduling.
    void testSchedulerIntegration()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        submitRequest(
            registry, 1, Priority::HIGH
        );

        const uint64_t mediumId =
            submitRequest(
                registry, 2, Priority::MEDIUM
            );

        const uint64_t lowId =
            submitRequest(
                registry, 3, Priority::LOW
            );

        RequestReservation reservation;

        // Simulate previously successful assignments.
        for (int block = 0; block < 5; ++block)
        {
            for (int i = 0; i < 5; ++i)
            {
                check(
                    scheduler.commitAssignment(
                        ALL,
                        Priority::HIGH,
                        ALL),
                    "HIGH scheduler setup failed"
                );
            }

            checkResult(
                registry.reserveNext(
                    scheduler, reservation),
                "MEDIUM reservation failed"
            );

            check(
                reservation.priority ==
                Priority::MEDIUM &&
                reservation.lbRequestId == mediumId,
                "Scheduler did not select MEDIUM"
            );

            checkResult(
                registry.cancelReservation(mediumId),
                "MEDIUM cancellation failed"
            );

            // Advance only the synthetic scheduler history.
            check(
                scheduler.commitAssignment(
                    ALL,
                    Priority::MEDIUM,
                    ALL),
                "MEDIUM scheduler setup failed"
            );
        }

        for (int i = 0; i < 5; ++i)
        {
            check(
                scheduler.commitAssignment(
                    ALL,
                    Priority::HIGH,
                    ALL),
                "Final HIGH scheduler setup failed"
            );
        }

        checkResult(
            registry.reserveNext(
                scheduler, reservation),
            "LOW reservation failed"
        );

        check(
            reservation.priority ==
            Priority::LOW &&
            reservation.lbRequestId == lowId,
            "Scheduler did not select LOW"
        );

        check(
            scheduler.getHighCount() == 5 &&
            scheduler.getMediumCount() == 5,
            "Reservation consumed scheduling credit"
        );

        checkResult(
            registry.cancelReservation(lowId),
            "LOW cancellation failed"
        );

        checkSemaphore(registry, 3);

        std::cout
            << "[PASS] Priority scheduler integration test\n";
    }

    // Tests reservation of requests from disconnected users.
    void testDisconnectedUserReservation()
    {
        RequestRegistry registry;

        PriorityScheduler scheduler;

        const uint64_t requestId =
            submitRequest(
                registry, 1, Priority::LOW
            );

        check(
            registry.markUserDisconnected(
                USER_SESSION
            ) == 1,
            "User disconnection was not registered"
        );

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(
                scheduler, reservation),
            "Disconnected user request reservation failed"
        );

        check(
            reservation.lbRequestId == requestId,
            "Incorrect disconnected user request"
        );

        RegisteredRequestInfo information;

        check(
            registry.getRequest(
                requestId, information),
            "Disconnected user request was lost"
        );

        check(
            !information.userConnected,
            "User connection state is incorrect"
        );

        checkResult(
            registry.cancelReservation(requestId),
            "Disconnected user reservation cleanup failed"
        );

        checkSemaphore(registry, 1);

        std::cout
            << "[PASS] Disconnected user reservation test\n";
    }
}

// Runs all request dispatcher reservation tests.
void runRequestRegistryDispatchTests()
{
    testEmptyReservation();

    testRequestReservation();

    testDuplicateReservation();

    testCancellationAndRetry();

    testSchedulerIntegration();

    testDisconnectedUserReservation();

    std::cout
        << "All request registry dispatch tests passed.\n";
}
