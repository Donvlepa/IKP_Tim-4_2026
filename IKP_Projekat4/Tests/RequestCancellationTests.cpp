#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "ShutdownDeadline.h"
#include "RequestRegistry.h"
#include "TestSuites.h"

namespace
{
    constexpr uint8_t REQUEST_DATA[] = { 10, 20, 30, 40, 50 };

    constexpr uint8_t RESULT_DATA[] = { 1, 2, 3 };

    void check(bool condition, const char* message)
    {
        if (!condition)
        {
            std::cerr << "[FAIL] " << message << "\n";
            std::abort();
        }
    }

    void checkResult(int result, const char* message)
    {
        if (result != 0)
        {
            std::cerr << "[FAIL] " << message
                << " | Error: " << result << "\n";

            std::abort();
        }
    }

    RequestDrainSnapshot getSnapshot(
        RequestRegistry& registry)
    {
        RequestDrainSnapshot snapshot;

        checkResult(
            registry.getDrainSnapshot(snapshot),
            "Drain snapshot failed"
        );

        check(snapshot.valid, "Invalid drain snapshot");

        return snapshot;
    }

    RegisteredRequestInfo getRequest(
        RequestRegistry& registry,
        uint64_t requestId)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(requestId, information),
            "Request metadata unavailable"
        );

        return information;
    }

    uint64_t submitRequest(
        RequestRegistry& registry,
        uint64_t clientId,
        Priority priority)
    {
        RequestPayload request;

        request.clientRequestId = clientId;
        request.priority = priority;
        request.data = REQUEST_DATA;

        request.dataSize =
            static_cast<uint32_t>(sizeof(REQUEST_DATA));

        uint64_t requestId = 0;

        checkResult(
            registry.submit(
                static_cast<SOCKET>(1000 + clientId),
                clientId,
                request,
                requestId),
            "Request submission failed"
        );

        check(requestId != 0, "Invalid request ID");

        return requestId;
    }

    RequestAssignment assignRequest(
        RequestRegistry& registry,
        uint64_t expectedId,
        uint64_t workerId)
    {
        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Request reservation failed"
        );

        check(
            reservation.lbRequestId == expectedId,
            "Incorrect request reservation"
        );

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

    ResultPayload makeResult(
        const RequestAssignment& assignment)
    {
        ResultPayload result;

        result.lbRequestId = assignment.lbRequestId;
        result.attemptId = assignment.attemptId;
        result.result = RESULT_DATA;

        result.resultSize =
            static_cast<uint32_t>(sizeof(RESULT_DATA));

        return result;
    }

    void completeRequest(
        RequestRegistry& registry,
        const RequestAssignment& assignment)
    {
        const ResultPayload result = makeResult(assignment);

        checkResult(
            registry.completeAssignment(
                assignment.workerId,
                result),
            "Request completion failed"
        );
    }

    void checkSignals(HANDLE semaphore, std::size_t expected)
    {
        check(semaphore != nullptr, "Semaphore unavailable");

        for (std::size_t i = 0; i < expected; ++i)
        {
            check(
                WaitForSingleObject(semaphore, 0) ==
                WAIT_OBJECT_0,
                "Missing semaphore signal"
            );
        }

        check(
            WaitForSingleObject(semaphore, 0) == WAIT_TIMEOUT,
            "Unexpected semaphore signal"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    static_cast<LONG>(expected),
                    nullptr) != FALSE,
                "Semaphore restoration failed"
            );
        }
    }

    void testShutdownDeadline()
    {
        RequestRegistry registry;

        const uint64_t requestId =
            submitRequest(registry, 101, Priority::HIGH);

        ShutdownSnapshot shutdown;

        shutdown.phase = ShutdownPhase::DRAINING;
        shutdown.drainStartedAtMs = 1000;

        const RequestDrainSnapshot pending =
            getSnapshot(registry);

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 10999, 10000
            ) == DrainDecision::Wait,
            "Shutdown expired before its deadline"
        );

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 11000, 10000
            ) == DrainDecision::TimeoutReached,
            "Exact shutdown deadline was not detected"
        );

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 12000, 10000
            ) == DrainDecision::TimeoutReached,
            "Expired shutdown deadline was not detected"
        );

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 11000
            ) == DrainDecision::TimeoutReached,
            "Default shutdown deadline is incorrect"
        );

        const RequestAssignment assignment =
            assignRequest(registry, requestId, 7);

        completeRequest(registry, assignment);

        const RequestDrainSnapshot completed =
            getSnapshot(registry);

        check(
            completed.isProcessingComplete() &&
            !completed.isDrained() &&
            completed.queuedResponses == 1,
            "Incorrect completed processing state"
        );

        check(
            ShutdownDeadline::evaluate(
                shutdown, completed, 15000, 10000
            ) == DrainDecision::ProcessingComplete,
            "Completed processing was incorrectly cancelled"
        );

        std::cout
            << "       9999 ms: WAIT\n"
            << "       10000 ms: TIMEOUT\n"
            << "       Completed processing: PRESERVED\n"
            << "[PASS] Shutdown deadline boundary test\n";
    }

    void testInvalidDeadline()
    {
        RequestRegistry registry;

        submitRequest(registry, 101, Priority::HIGH);

        const RequestDrainSnapshot pending =
            getSnapshot(registry);

        ShutdownSnapshot shutdown;

        shutdown.phase = ShutdownPhase::DRAINING;
        shutdown.drainStartedAtMs = 1000;

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 1000, 0
            ) == DrainDecision::Invalid,
            "Zero shutdown timeout accepted"
        );

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 1000, INFINITE
            ) == DrainDecision::Invalid,
            "Infinite shutdown timeout accepted"
        );

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 999
            ) == DrainDecision::Invalid,
            "Invalid monotonic timestamp accepted"
        );

        RequestDrainSnapshot invalid;

        check(
            ShutdownDeadline::evaluate(
                shutdown, invalid, 1000
            ) == DrainDecision::Invalid,
            "Invalid drain snapshot accepted"
        );

        shutdown.phase = ShutdownPhase::RUNNING;

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 1000
            ) == DrainDecision::Invalid,
            "Deadline evaluated before draining"
        );

        shutdown.phase = ShutdownPhase::STOPPED;

        check(
            ShutdownDeadline::evaluate(
                shutdown, pending, 1000
            ) == DrainDecision::Invalid,
            "Deadline evaluated after shutdown"
        );

        std::cout
            << "[PASS] Invalid shutdown deadline protection test\n";
    }

    void testEmptyCancellation()
    {
        RequestRegistry registry;

        RequestCancellationResult cancellation;

        cancellation.cancelledQueued = 99;
        cancellation.cancelledInProgress = 99;

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Empty cancellation failed"
        );

        check(
            cancellation.getTotalCancelled() == 0 &&
            getSnapshot(registry).isDrained(),
            "Empty cancellation created work"
        );

        checkSignals(registry.getRequestsSemaphore(), 0);
        checkSignals(registry.getResponsesSemaphore(), 0);

        RequestRegistry invalidRegistry(0);

        check(
            invalidRegistry.cancelUnfinishedRequests(
                cancellation
            ) != 0 &&
            cancellation.getTotalCancelled() == 0,
            "Invalid registry accepted cancellation"
        );

        std::cout
            << "[PASS] Empty and invalid registry cancellation test\n";
    }

    void testReservedRequestProtection()
    {
        RequestRegistry registry;

        const uint64_t requestId =
            submitRequest(registry, 101, Priority::HIGH);

        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Request reservation failed"
        );

        RequestCancellationResult cancellation;

        check(
            registry.cancelUnfinishedRequests(
                cancellation
            ) == WSAEALREADY &&
            cancellation.getTotalCancelled() == 0,
            "Cancellation bypassed dispatcher reservation"
        );

        const RequestDrainSnapshot reserved =
            getSnapshot(registry);

        check(
            reserved.reservedRequestId == requestId &&
            reserved.queuedRequests == 1 &&
            reserved.cancelledRequests == 0 &&
            reserved.queuedResponses == 0,
            "Rejected cancellation changed request state"
        );

        checkSignals(registry.getRequestsSemaphore(), 0);

        checkResult(
            registry.cancelReservation(requestId),
            "Dispatcher reservation cleanup failed"
        );

        checkSignals(registry.getRequestsSemaphore(), 1);

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Cancellation after reservation cleanup failed"
        );

        const RequestDrainSnapshot final =
            getSnapshot(registry);

        check(
            cancellation.cancelledQueued == 1 &&
            cancellation.cancelledInProgress == 0 &&
            final.reservedRequestId == 0 &&
            final.cancelledRequests == 1 &&
            final.queuedRequests == 0 &&
            final.queuedResponses == 1 &&
            final.isProcessingComplete() &&
            !final.isDrained(),
            "Incorrect cancellation after reservation cleanup"
        );

        checkSignals(registry.getRequestsSemaphore(), 0);
        checkSignals(registry.getResponsesSemaphore(), 1);

        std::cout
            << "[PASS] Dispatcher reservation cancellation protection test\n";
    }

    void testMixedCancellation()
    {
        RequestRegistry registry;

        const uint64_t handledId =
            submitRequest(registry, 101, Priority::HIGH);

        const RequestAssignment handled =
            assignRequest(registry, handledId, 7);

        completeRequest(registry, handled);

        check(
            registry.markUserDisconnected(101) == 1,
            "Completed user disconnection failed"
        );

        const ResponseDeliveryResult skipped =
            registry.deliverNextResponse();

        check(
            skipped.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&
            skipped.lbRequestId == handledId,
            "Completed response finalization failed"
        );

        const uint64_t completedId =
            submitRequest(registry, 102, Priority::HIGH);

        const RequestAssignment completed =
            assignRequest(registry, completedId, 7);

        completeRequest(registry, completed);

        const uint64_t activeHighId =
            submitRequest(registry, 103, Priority::HIGH);

        const RequestAssignment activeHigh =
            assignRequest(registry, activeHighId, 7);

        const uint64_t activeMediumId =
            submitRequest(registry, 104, Priority::MEDIUM);

        const RequestAssignment activeMedium =
            assignRequest(registry, activeMediumId, 8);

        const uint64_t queuedHighId =
            submitRequest(registry, 105, Priority::HIGH);

        const uint64_t queuedMediumId =
            submitRequest(registry, 106, Priority::MEDIUM);

        const uint64_t queuedLowId =
            submitRequest(registry, 107, Priority::LOW);

        check(
            registry.markUserDisconnected(104) == 1,
            "Active user disconnection failed"
        );

        const RequestDrainSnapshot before =
            getSnapshot(registry);

        check(
            before.totalRequests == 7 &&
            before.queuedRequests == 3 &&
            before.inProgressRequests == 2 &&
            before.completedRequests == 2 &&
            before.cancelledRequests == 0 &&
            before.queuedResponses == 1 &&
            before.undeliveredResponses == 1,
            "Incorrect initial cancellation state"
        );

        const uint64_t ids[] =
        {
            activeHighId,
            activeMediumId,
            queuedHighId,
            queuedMediumId,
            queuedLowId
        };

        RegisteredRequestInfo original[5];

        for (std::size_t i = 0; i < 5; ++i)
        {
            original[i] = getRequest(registry, ids[i]);
        }

        checkSignals(registry.getRequestsSemaphore(), 3);
        checkSignals(registry.getResponsesSemaphore(), 1);

        RequestCancellationResult cancellation;

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Mixed request cancellation failed"
        );

        check(
            cancellation.cancelledQueued == 3 &&
            cancellation.cancelledInProgress == 2 &&
            cancellation.getTotalCancelled() == 5,
            "Incorrect cancellation counters"
        );

        const RequestDrainSnapshot after =
            getSnapshot(registry);

        check(
            after.totalRequests == 7 &&
            after.queuedRequests == 0 &&
            after.inProgressRequests == 0 &&
            after.completedRequests == 2 &&
            after.cancelledRequests == 5 &&
            after.queuedHighRequests == 0 &&
            after.queuedMediumRequests == 0 &&
            after.queuedLowRequests == 0 &&
            after.reservedRequestId == 0 &&
            after.queuedResponses == 6 &&
            after.activeResponses == 0 &&
            after.undeliveredResponses == 1 &&
            after.sentResponses == 0 &&
            after.isProcessingComplete() &&
            !after.isDrained(),
            "Incorrect post-cancellation drain state"
        );

        for (std::size_t i = 0; i < 5; ++i)
        {
            const RegisteredRequestInfo current =
                getRequest(registry, ids[i]);

            check(
                current.status == RequestStatus::CANCELLED &&
                current.lbRequestId == original[i].lbRequestId &&
                current.clientRequestId == original[i].clientRequestId &&
                current.userSessionId == original[i].userSessionId &&
                current.userSocket == original[i].userSocket &&
                current.priority == original[i].priority &&
                current.attemptId == original[i].attemptId &&
                current.userConnected == original[i].userConnected &&
                current.assignedWorkerId == 0 &&
                !current.responseSent &&
                current.dataSize == sizeof(REQUEST_DATA),
                "Cancellation corrupted request metadata"
            );

            uint8_t copied[sizeof(REQUEST_DATA)] = {};

            uint32_t bytesCopied = 0;

            check(
                registry.copyRequestData(
                    ids[i],
                    copied,
                    sizeof(copied),
                    bytesCopied) &&
                bytesCopied == sizeof(REQUEST_DATA) &&
                std::memcmp(
                    copied,
                    REQUEST_DATA,
                    sizeof(REQUEST_DATA)
                ) == 0,
                "Cancellation corrupted request payload"
            );
        }

        const RegisteredRequestInfo preserved =
            getRequest(registry, completedId);

        check(
            preserved.status == RequestStatus::COMPLETED &&
            preserved.attemptId == completed.attemptId &&
            preserved.assignedWorkerId == completed.workerId &&
            !preserved.responseSent &&
            preserved.userConnected,
            "Completed request was modified"
        );

        uint8_t copiedResult[sizeof(RESULT_DATA)] = {};

        uint32_t resultSize = 0;

        check(
            registry.copyResultData(
                completedId,
                copiedResult,
                sizeof(copiedResult),
                resultSize) &&
            resultSize == sizeof(RESULT_DATA) &&
            std::memcmp(
                copiedResult,
                RESULT_DATA,
                sizeof(RESULT_DATA)
            ) == 0,
            "Completed result was corrupted"
        );

        check(
            getRequest(registry, handledId).status ==
            RequestStatus::COMPLETED &&
            !getRequest(registry, handledId).userConnected,
            "Finalized response was modified"
        );

        checkSignals(registry.getRequestsSemaphore(), 0);
        checkSignals(registry.getResponsesSemaphore(), 6);

        std::cout
            << "       Cancelled queued requests: "
            << cancellation.cancelledQueued << "\n"
            << "       Cancelled active requests: "
            << cancellation.cancelledInProgress << "\n"
            << "       Preserved completed requests: "
            << after.completedRequests << "\n"
            << "       Pending responses: "
            << after.queuedResponses << "\n"
            << "[PASS] Mixed request cancellation and result preservation test\n";

        const ResultPayload staleHigh = makeResult(activeHigh);

        const ResultPayload staleMedium =
            makeResult(activeMedium);

        check(
            registry.completeAssignment(
                activeHigh.workerId,
                staleHigh
            ) == WSAEINVAL &&
            registry.completeAssignment(
                activeMedium.workerId,
                staleMedium
            ) == WSAEINVAL,
            "Cancelled request accepted a late RESULT"
        );

        check(
            registry.requeueAssignment(
                activeHighId,
                activeHigh.workerId,
                activeHigh.attemptId
            ) == WSAEINVAL &&
            registry.requeueAssignment(
                activeMediumId,
                activeMedium.workerId,
                activeMedium.attemptId
            ) == WSAEINVAL,
            "Cancelled assignment was requeued"
        );

        PriorityScheduler scheduler;

        RequestReservation reservation;

        check(
            registry.reserveNext(
                scheduler,
                reservation
            ) == WSAEWOULDBLOCK,
            "Cancelled request was reserved again"
        );

        check(
            getRequest(registry, activeHighId).status ==
            RequestStatus::CANCELLED &&
            getRequest(registry, activeMediumId).status ==
            RequestStatus::CANCELLED,
            "Late worker events changed cancellation state"
        );

        std::cout
            << "[PASS] Late RESULT and requeue cancellation protection test\n";

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Repeated cancellation failed"
        );

        const RequestDrainSnapshot repeated =
            getSnapshot(registry);

        check(
            cancellation.getTotalCancelled() == 0 &&
            repeated.cancelledRequests == 5 &&
            repeated.completedRequests == 2 &&
            repeated.queuedResponses == 6 &&
            repeated.undeliveredResponses == 1,
            "Repeated cancellation duplicated responses"
        );

        checkSignals(registry.getRequestsSemaphore(), 0);
        checkSignals(registry.getResponsesSemaphore(), 6);

        checkResult(
            registry.getFatalError(),
            "Cancellation caused a registry failure"
        );

        std::cout
            << "[PASS] Repeated cancellation and response duplication protection test\n";
    }
}

// Runs shutdown timeout and request cancellation tests.
void runRequestCancellationTests()
{
    testShutdownDeadline();

    testInvalidDeadline();

    testEmptyCancellation();

    testReservedRequestProtection();

    testMixedCancellation();

    std::cout
        << "All request cancellation tests passed.\n";
}