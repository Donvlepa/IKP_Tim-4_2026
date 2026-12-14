#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "RequestRegistry.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr uint64_t WORKER_ID = 7;

    constexpr uint64_t USER_SESSION_ID = 1;

    constexpr SOCKET USER_SOCKET =
        static_cast<SOCKET>(100);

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

    uint64_t submitRequest(
        RequestRegistry& registry,
        Priority priority = Priority::HIGH)
    {
        const uint8_t data[] =
        {
            10, 20, 30, 40, 50
        };

        RequestPayload request;

        request.clientRequestId = 123;

        request.priority = priority;

        request.dataSize =
            static_cast<uint32_t>(
                sizeof(data)
                );

        request.data = data;

        uint64_t lbRequestId = 0;

        checkResult(
            registry.submit(
                USER_SOCKET,
                USER_SESSION_ID,
                request,
                lbRequestId),
            "Request submission failed"
        );

        check(
            lbRequestId != 0,
            "Invalid Load Balancer request ID"
        );

        return lbRequestId;
    }

    RequestAssignment assignRequest(
        RequestRegistry& registry,
        uint64_t lbRequestId,
        uint64_t workerId = WORKER_ID)
    {
        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(
                scheduler,
                reservation),
            "Request reservation failed"
        );

        check(
            reservation.lbRequestId ==
            lbRequestId,
            "Incorrect reserved request"
        );

        RequestAssignment assignment;

        checkResult(
            registry.startAssignment(
                reservation.lbRequestId,
                workerId,
                assignment),
            "Request assignment failed"
        );

        return assignment;
    }

    ResultPayload makeResult(
        const RequestAssignment& assignment,
        const uint8_t* data,
        uint32_t size)
    {
        ResultPayload result;

        result.lbRequestId =
            assignment.lbRequestId;

        result.attemptId =
            assignment.attemptId;

        result.result = data;

        result.resultSize = size;

        return result;
    }

    RegisteredRequestInfo getRequest(
        RequestRegistry& registry,
        uint64_t lbRequestId)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(
                lbRequestId,
                information),
            "Request metadata retrieval failed"
        );

        return information;
    }

    void checkEmptyQueues(
        RequestRegistry& registry)
    {
        check(
            registry.getQueueSize(
                Priority::HIGH) == 0 &&

            registry.getQueueSize(
                Priority::MEDIUM) == 0 &&

            registry.getQueueSize(
                Priority::LOW) == 0,
            "Unexpected queued requests"
        );

        check(
            WaitForSingleObject(
                registry.getRequestsSemaphore(),
                0
            ) == WAIT_TIMEOUT,
            "Unexpected request semaphore signal"
        );
    }

    void testSuccessfulCompletion()
    {
        RequestRegistry registry;

        check(
            registry.isValid(),
            "Registry initialization failed"
        );

        const uint64_t id =
            submitRequest(registry);

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        const uint8_t data[] =
        {
            0, 0, 0, 5,
            0, 0, 0, 150,
            10, 50
        };

        const ResultPayload result =
            makeResult(
                assignment,
                data,
                sizeof(data)
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "Request completion failed"
        );

        const RegisteredRequestInfo information =
            getRequest(
                registry,
                id
            );

        check(
            information.lbRequestId == id &&
            information.clientRequestId == 123 &&

            information.status ==
            RequestStatus::COMPLETED &&

            information.assignedWorkerId ==
            WORKER_ID &&

            information.attemptId ==
            assignment.attemptId &&

            information.userConnected &&
            !information.responseSent,
            "Incorrect completed request metadata"
        );

        uint8_t output[sizeof(data)] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied),
            "Result copy failed"
        );

        check(
            bytesCopied == sizeof(data) &&

            std::memcmp(
                data,
                output,
                sizeof(data)
            ) == 0,
            "Incorrect completed result"
        );

        checkEmptyQueues(registry);

        check(
            registry.size() == 1 &&
            registry.getFatalError() == 0,
            "Incorrect completed registry state"
        );

        std::cout
            << "       Completed request ID: "
            << id << "\n"

            << "       Stored result bytes: "
            << bytesCopied << "\n";

        std::cout
            << "[PASS] Successful request completion test\n";
    }

    void testResultOwnership()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(registry);

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        uint8_t data[] =
        {
            10, 20, 30, 40
        };

        const uint8_t expected[] =
        {
            10, 20, 30, 40
        };

        const ResultPayload result =
            makeResult(
                assignment,
                data,
                sizeof(data)
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "Request completion failed"
        );

        std::memset(
            data,
            255,
            sizeof(data)
        );

        uint8_t output[sizeof(expected)] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied),
            "Result copy failed"
        );

        check(
            bytesCopied == sizeof(expected) &&

            std::memcmp(
                output,
                expected,
                sizeof(expected)
            ) == 0,
            "Registry does not own its result"
        );

        std::memset(
            output,
            0,
            sizeof(output)
        );

        check(
            registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied),
            "Repeated result copy failed"
        );

        check(
            std::memcmp(
                output,
                expected,
                sizeof(expected)
            ) == 0,
            "Output buffer modified registry data"
        );

        const uint8_t expectedRequest[] =
        {
            10, 20, 30, 40, 50
        };

        uint8_t requestOutput[
            sizeof(expectedRequest)
        ] = {};

            check(
                registry.copyRequestData(
                    id,
                    requestOutput,
                    sizeof(requestOutput),
                    bytesCopied),
                "Original request copy failed"
            );

            check(
                bytesCopied ==
                sizeof(expectedRequest) &&

                std::memcmp(
                    requestOutput,
                    expectedRequest,
                    sizeof(expectedRequest)
                ) == 0,
                "Completion modified original request data"
            );

            std::cout
                << "[PASS] Completed result ownership test\n";
    }

    void testDuplicateResult()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(registry);

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        const uint8_t firstData[] =
        {
            10, 20, 30
        };

        const uint8_t duplicateData[] =
        {
            90, 80, 70
        };

        ResultPayload result =
            makeResult(
                assignment,
                firstData,
                sizeof(firstData)
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "First result was rejected"
        );

        result.result =
            duplicateData;

        check(
            registry.completeAssignment(
                WORKER_ID,
                result
            ) == WSAEINVAL,
            "Duplicate result was accepted"
        );

        uint8_t output[sizeof(firstData)] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied),
            "Completed result retrieval failed"
        );

        check(
            bytesCopied == sizeof(firstData) &&

            std::memcmp(
                output,
                firstData,
                sizeof(firstData)
            ) == 0,
            "Duplicate result overwrote original result"
        );

        check(
            registry.requeueAssignment(
                id,
                WORKER_ID,
                assignment.attemptId
            ) == WSAEINVAL,
            "Completed request was requeued"
        );

        checkEmptyQueues(registry);

        std::cout
            << "[PASS] Duplicate result protection test\n";
    }

    void testInvalidResults()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(registry);

        const uint8_t data[] =
        {
            10, 20, 30
        };

        ResultPayload queuedResult;

        queuedResult.lbRequestId = id;
        queuedResult.attemptId = 1;
        queuedResult.result = data;
        queuedResult.resultSize = sizeof(data);

        check(
            registry.completeAssignment(
                WORKER_ID,
                queuedResult
            ) == WSAEINVAL,
            "Queued request was completed"
        );

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        const ResultPayload valid =
            makeResult(
                assignment,
                data,
                sizeof(data)
            );

        ResultPayload invalid = valid;

        invalid.lbRequestId = 0;

        check(
            registry.completeAssignment(
                WORKER_ID,
                invalid
            ) == WSAEINVAL,
            "Zero request ID accepted"
        );

        invalid = valid;
        invalid.lbRequestId = id + 100;

        check(
            registry.completeAssignment(
                WORKER_ID,
                invalid
            ) == WSAEINVAL,
            "Unknown request ID accepted"
        );

        invalid = valid;
        invalid.attemptId = 0;

        check(
            registry.completeAssignment(
                WORKER_ID,
                invalid
            ) == WSAEINVAL,
            "Zero attempt ID accepted"
        );

        invalid = valid;
        invalid.attemptId++;

        check(
            registry.completeAssignment(
                WORKER_ID,
                invalid
            ) == WSAEINVAL,
            "Incorrect attempt ID accepted"
        );

        check(
            registry.completeAssignment(
                WORKER_ID + 1,
                valid
            ) == WSAEINVAL,
            "Incorrect worker ID accepted"
        );

        check(
            registry.completeAssignment(
                0,
                valid
            ) == WSAEINVAL,
            "Zero worker ID accepted"
        );

        invalid = valid;
        invalid.result = nullptr;

        check(
            registry.completeAssignment(
                WORKER_ID,
                invalid
            ) == WSAEINVAL,
            "Missing result data accepted"
        );

        invalid = valid;

        invalid.resultSize =
            Constants::MAX_RESULT_DATA_SIZE + 1;

        check(
            registry.completeAssignment(
                WORKER_ID,
                invalid
            ) == WSAEINVAL,
            "Oversized result accepted"
        );

        const RegisteredRequestInfo information =
            getRequest(
                registry,
                id
            );

        check(
            information.status ==
            RequestStatus::IN_PROGRESS &&

            information.assignedWorkerId ==
            WORKER_ID &&

            information.attemptId ==
            assignment.attemptId &&

            !information.responseSent,
            "Invalid result modified request state"
        );

        checkEmptyQueues(registry);

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                valid),
            "Valid result rejected after invalid results"
        );

        std::cout
            << "[PASS] Invalid request result rejection test\n";
    }

    void testStaleAttempt()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(
                registry,
                Priority::MEDIUM
            );

        const RequestAssignment first =
            assignRequest(
                registry,
                id
            );

        const uint8_t oldData[] =
        {
            10, 20, 30
        };

        const ResultPayload oldResult =
            makeResult(
                first,
                oldData,
                sizeof(oldData)
            );

        checkResult(
            registry.requeueAssignment(
                id,
                WORKER_ID,
                first.attemptId),
            "Request requeue failed"
        );

        check(
            registry.completeAssignment(
                WORKER_ID,
                oldResult
            ) == WSAEINVAL,
            "Old result accepted while request was queued"
        );

        const RequestAssignment second =
            assignRequest(
                registry,
                id
            );

        check(
            second.attemptId ==
            first.attemptId + 1,
            "Attempt ID was not incremented"
        );

        check(
            registry.completeAssignment(
                WORKER_ID,
                oldResult
            ) == WSAEINVAL,
            "Old result accepted after reassignment"
        );

        const uint8_t newData[] =
        {
            40, 50, 60
        };

        const ResultPayload newResult =
            makeResult(
                second,
                newData,
                sizeof(newData)
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                newResult),
            "Current attempt result rejected"
        );

        const RegisteredRequestInfo information =
            getRequest(
                registry,
                id
            );

        check(
            information.status ==
            RequestStatus::COMPLETED &&

            information.attemptId ==
            second.attemptId,
            "Incorrect completed attempt"
        );

        uint8_t output[sizeof(newData)] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied),
            "Current result copy failed"
        );

        check(
            bytesCopied == sizeof(newData) &&

            std::memcmp(
                output,
                newData,
                sizeof(newData)
            ) == 0,
            "Stale result modified current result"
        );

        checkEmptyQueues(registry);

        std::cout
            << "       Rejected attempt: "
            << first.attemptId << "\n"

            << "       Accepted attempt: "
            << second.attemptId << "\n";

        std::cout
            << "[PASS] Stale result attempt protection test\n";
    }

    void testDisconnectedUser()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(registry);

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        check(
            registry.markUserDisconnected(
                USER_SESSION_ID
            ) == 1,
            "User disconnection was not recorded"
        );

        const uint8_t data[] =
        {
            10, 20, 30
        };

        const ResultPayload result =
            makeResult(
                assignment,
                data,
                sizeof(data)
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "Disconnected user request was not completed"
        );

        const RegisteredRequestInfo information =
            getRequest(
                registry,
                id
            );

        check(
            information.status ==
            RequestStatus::COMPLETED &&

            !information.userConnected &&
            !information.responseSent,
            "Incorrect disconnected user completion state"
        );

        uint8_t output[sizeof(data)] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied),
            "Disconnected user result was not stored"
        );

        check(
            bytesCopied == sizeof(data) &&

            std::memcmp(
                output,
                data,
                sizeof(data)
            ) == 0,
            "Incorrect disconnected user result"
        );

        std::cout
            << "[PASS] Disconnected user completion test\n";
    }

    void testEmptyResult()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(
                registry,
                Priority::LOW
            );

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        const ResultPayload result =
            makeResult(
                assignment,
                nullptr,
                0
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "Empty result completion failed"
        );

        uint32_t bytesCopied = 999;

        check(
            registry.copyResultData(
                id,
                nullptr,
                0,
                bytesCopied),
            "Empty result copy failed"
        );

        check(
            bytesCopied == 0,
            "Incorrect empty result size"
        );

        check(
            getRequest(registry, id).status ==
            RequestStatus::COMPLETED,
            "Empty result request was not completed"
        );

        check(
            registry.completeAssignment(
                WORKER_ID,
                result
            ) == WSAEINVAL,
            "Duplicate empty result accepted"
        );

        std::cout
            << "[PASS] Empty result completion test\n";
    }

    void testMaximumResult()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(registry);

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        uint8_t data[
            Constants::MAX_RESULT_DATA_SIZE
        ];

        uint8_t output[
            Constants::MAX_RESULT_DATA_SIZE
        ] = {};

            for (uint32_t i = 0;
                i < Constants::MAX_RESULT_DATA_SIZE;
                ++i)
            {
                data[i] =
                    static_cast<uint8_t>(i % 256);
            }

            const ResultPayload result =
                makeResult(
                    assignment,
                    data,
                    sizeof(data)
                );

            checkResult(
                registry.completeAssignment(
                    WORKER_ID,
                    result),
                "Maximum result completion failed"
            );

            uint32_t bytesCopied = 0;

            check(
                registry.copyResultData(
                    id,
                    output,
                    sizeof(output),
                    bytesCopied),
                "Maximum result copy failed"
            );

            check(
                bytesCopied ==
                Constants::MAX_RESULT_DATA_SIZE &&

                std::memcmp(
                    data,
                    output,
                    sizeof(data)
                ) == 0,
                "Incorrect maximum result data"
            );

            std::cout
                << "       Stored result bytes: "
                << bytesCopied << "\n";

            std::cout
                << "[PASS] Maximum result completion test\n";
    }

    void testInvalidResultCopy()
    {
        RequestRegistry registry;

        const uint64_t id =
            submitRequest(registry);

        uint8_t output[] =
        {
            255, 255, 255
        };

        uint32_t bytesCopied = 999;

        check(
            !registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied) &&

            bytesCopied == 0,
            "Queued result copy was accepted"
        );

        const RequestAssignment assignment =
            assignRequest(
                registry,
                id
            );

        bytesCopied = 999;

        check(
            !registry.copyResultData(
                id,
                output,
                sizeof(output),
                bytesCopied) &&

            bytesCopied == 0,
            "Active assignment result copy was accepted"
        );

        const uint8_t data[] =
        {
            10, 20, 30
        };

        const ResultPayload result =
            makeResult(
                assignment,
                data,
                sizeof(data)
            );

        checkResult(
            registry.completeAssignment(
                WORKER_ID,
                result),
            "Request completion failed"
        );

        bytesCopied = 999;

        check(
            !registry.copyResultData(
                id,
                output,
                sizeof(output) - 1,
                bytesCopied) &&

            bytesCopied == 0,
            "Small output buffer accepted"
        );

        bytesCopied = 999;

        check(
            !registry.copyResultData(
                id,
                nullptr,
                sizeof(output),
                bytesCopied) &&

            bytesCopied == 0,
            "Null output buffer accepted"
        );

        bytesCopied = 999;

        check(
            !registry.copyResultData(
                id + 100,
                output,
                sizeof(output),
                bytesCopied) &&

            bytesCopied == 0,
            "Unknown request result copy accepted"
        );

        check(
            output[0] == 255 &&
            output[1] == 255 &&
            output[2] == 255,
            "Failed copy modified output data"
        );

        std::cout
            << "[PASS] Invalid completed result copy test\n";
    }

    struct RaceContext
    {
        RequestRegistry* registry = nullptr;

        HANDLE startEvent = nullptr;

        ResultPayload result;

        int completionError = WSAEINVAL;

        int requeueError = WSAEINVAL;
    };

    unsigned __stdcall completionThread(
        void* parameter)
    {
        RaceContext* context =
            static_cast<RaceContext*>(
                parameter
                );

        if (WaitForSingleObject(
            context->startEvent,
            INFINITE
        ) != WAIT_OBJECT_0)
        {
            context->completionError =
                ERROR_INVALID_DATA;

            return 1;
        }

        context->completionError =
            context->registry->completeAssignment(
                WORKER_ID,
                context->result
            );

        return 0;
    }

    unsigned __stdcall requeueThread(
        void* parameter)
    {
        RaceContext* context =
            static_cast<RaceContext*>(
                parameter
                );

        if (WaitForSingleObject(
            context->startEvent,
            INFINITE
        ) != WAIT_OBJECT_0)
        {
            context->requeueError =
                ERROR_INVALID_DATA;

            return 1;
        }

        context->requeueError =
            context->registry->requeueAssignment(
                context->result.lbRequestId,
                WORKER_ID,
                context->result.attemptId
            );

        return 0;
    }

    void testConcurrentCompletionAndRequeue()
    {
        constexpr uint32_t ITERATIONS = 32;

        uint32_t completionWins = 0;

        uint32_t requeueWins = 0;

        for (uint32_t i = 0;
            i < ITERATIONS;
            ++i)
        {
            RequestRegistry registry;

            const uint64_t id =
                submitRequest(registry);

            const RequestAssignment assignment =
                assignRequest(
                    registry,
                    id
                );

            const uint8_t data[] =
            {
                10, 20, 30
            };

            RaceContext context;

            context.registry =
                &registry;

            context.result =
                makeResult(
                    assignment,
                    data,
                    sizeof(data)
                );

            context.startEvent =
                CreateEventW(
                    nullptr,
                    TRUE,
                    FALSE,
                    nullptr
                );

            check(
                context.startEvent != nullptr,
                "Race start event creation failed"
            );

            HANDLE threads[2] = {};

            threads[0] =
                reinterpret_cast<HANDLE>(
                    _beginthreadex(
                        nullptr,
                        0,
                        completionThread,
                        &context,
                        0,
                        nullptr
                    )
                    );

            threads[1] =
                reinterpret_cast<HANDLE>(
                    _beginthreadex(
                        nullptr,
                        0,
                        requeueThread,
                        &context,
                        0,
                        nullptr
                    )
                    );

            check(
                threads[0] != nullptr &&
                threads[1] != nullptr,
                "Race thread creation failed"
            );

            check(
                SetEvent(context.startEvent) != FALSE,
                "Race start signal failed"
            );

            check(
                WaitForMultipleObjects(
                    2,
                    threads,
                    TRUE,
                    5000
                ) == WAIT_OBJECT_0,
                "Race thread join failed"
            );

            CloseHandle(threads[0]);

            CloseHandle(threads[1]);

            CloseHandle(context.startEvent);

            const bool completionSucceeded =
                context.completionError == 0;

            const bool requeueSucceeded =
                context.requeueError == 0;

            check(
                completionSucceeded !=
                requeueSucceeded,
                "Both competing operations succeeded or failed"
            );

            const RegisteredRequestInfo information =
                getRequest(
                    registry,
                    id
                );

            if (completionSucceeded)
            {
                ++completionWins;

                check(
                    context.requeueError ==
                    WSAEINVAL &&

                    information.status ==
                    RequestStatus::COMPLETED,
                    "Completion race produced invalid state"
                );

                checkEmptyQueues(registry);

                uint8_t output[sizeof(data)] = {};

                uint32_t bytesCopied = 0;

                check(
                    registry.copyResultData(
                        id,
                        output,
                        sizeof(output),
                        bytesCopied),
                    "Winning result was not stored"
                );

                check(
                    bytesCopied == sizeof(data) &&

                    std::memcmp(
                        output,
                        data,
                        sizeof(data)
                    ) == 0,
                    "Winning result data mismatch"
                );
            }
            else
            {
                ++requeueWins;

                check(
                    context.completionError ==
                    WSAEINVAL &&

                    information.status ==
                    RequestStatus::QUEUED &&

                    information.assignedWorkerId == 0,
                    "Requeue race produced invalid state"
                );

                check(
                    registry.getQueueSize(
                        Priority::HIGH
                    ) == 1,
                    "Requeued request missing"
                );

                check(
                    WaitForSingleObject(
                        registry.getRequestsSemaphore(),
                        0
                    ) == WAIT_OBJECT_0,
                    "Requeued request signal missing"
                );

                check(
                    WaitForSingleObject(
                        registry.getRequestsSemaphore(),
                        0
                    ) == WAIT_TIMEOUT,
                    "Duplicate semaphore signal detected"
                );

                check(
                    ReleaseSemaphore(
                        registry.getRequestsSemaphore(),
                        1,
                        nullptr
                    ) != FALSE,
                    "Request semaphore restoration failed"
                );

                uint8_t output[sizeof(data)] = {};

                uint32_t bytesCopied = 0;

                check(
                    !registry.copyResultData(
                        id,
                        output,
                        sizeof(output),
                        bytesCopied),
                    "Requeued request retained a completed result"
                );
            }

            check(
                registry.getFatalError() == 0,
                "Fatal registry error during race test"
            );
        }

        check(
            completionWins + requeueWins ==
            ITERATIONS,
            "Incorrect race outcome count"
        );

        std::cout
            << "       Race iterations: "
            << ITERATIONS << "\n"

            << "       Completion wins: "
            << completionWins << "\n"

            << "       Requeue wins: "
            << requeueWins << "\n";

        std::cout
            << "[PASS] Concurrent completion and requeue test\n";
    }

    void testInvalidRegistry()
    {
        RequestRegistry registry(0);

        check(
            !registry.isValid(),
            "Invalid registry became active"
        );

        const uint8_t data[] =
        {
            10
        };

        ResultPayload result;

        result.lbRequestId = 1;
        result.attemptId = 1;
        result.result = data;
        result.resultSize = sizeof(data);

        check(
            registry.completeAssignment(
                WORKER_ID,
                result
            ) == WSAEINVAL,
            "Invalid registry accepted result"
        );

        std::cout
            << "[PASS] Invalid completion registry test\n";
    }
}

// Runs all request registry completion tests.
void runRequestRegistryCompletionTests()
{
    testSuccessfulCompletion();

    testResultOwnership();

    testDuplicateResult();

    testInvalidResults();

    testStaleAttempt();

    testDisconnectedUser();

    testEmptyResult();

    testMaximumResult();

    testInvalidResultCopy();

    testConcurrentCompletionAndRequeue();

    testInvalidRegistry();

    std::cout
        << "All request registry completion tests passed.\n";
}