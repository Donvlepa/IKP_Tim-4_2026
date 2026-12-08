#include <winsock2.h>
#include <Windows.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "WinsockContext.h"
#include "TcpClient.h"
#include "ConnectionHandoff.h"
#include "TurReceiver.h"
#include "TwrReceiver.h"
#include "DispatcherThread.h"
#include "ResponseThread.h"
#include "WorkerProcessingThread.h"
#include "UserResponseReceiver.h"
#include "RequestRegistry.h"
#include "WorkerRegistry.h"
#include "RequestProcessor.h"
#include "MessageIO.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 10000;

    constexpr std::size_t RESPONSE_BYTES =
        Constants::HEADER_SIZE +
        Constants::RESPONSE_FIXED_SIZE +
        RequestProcessor::RESULT_SIZE;

    constexpr std::size_t RESULT_BYTES =
        Constants::HEADER_SIZE +
        Constants::RESULT_FIXED_SIZE +
        RequestProcessor::RESULT_SIZE;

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

    // Owns the worker sending critical section.
    struct SendLock
    {
        CRITICAL_SECTION lock;

        SendLock()
        {
            InitializeCriticalSection(
                &lock
            );
        }

        ~SendLock()
        {
            DeleteCriticalSection(
                &lock
            );
        }

        SendLock(const SendLock&) = delete;

        SendLock& operator=(
            const SendLock&
            ) = delete;
    };

    // Owns the complete request processing subsystem.
    struct ProcessingSystem
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        ConnectionHandoff handoff;

        TurReceiver tur;

        TwrReceiver twr;

        DispatcherThread td;

        ResponseThread to;

        ProcessingSystem()
            : tur(handoff, requests),
            twr(handoff, workers, requests),
            td(requests, workers),
            to(requests)
        {
            checkResult(
                twr.start(),
                "TWR startup failed"
            );

            checkResult(
                tur.start(
                    "127.0.0.1",
                    0),
                "TUR startup failed"
            );

            checkResult(
                to.start(),
                "TO startup failed"
            );
        }

        void checkHealth()
        {
            checkResult(
                requests.getFatalError(),
                "Request Registry internal error"
            );

            checkResult(
                workers.getFatalError(),
                "Worker Registry internal error"
            );

            checkResult(
                tur.getStatistics().lastError,
                "TUR internal error"
            );

            checkResult(
                twr.getStatistics().lastError,
                "TWR internal error"
            );

            checkResult(
                td.getStatistics().lastError,
                "TD internal error"
            );

            checkResult(
                to.getStatistics().lastError,
                "TO internal error"
            );
        }

        template<typename Predicate>
        void waitUntil(
            Predicate predicate,
            const char* message)
        {
            const uint64_t started =
                GetTickCount64();

            while (true)
            {
                checkHealth();

                if (predicate())
                {
                    return;
                }

                check(
                    GetTickCount64() - started <
                    TEST_TIMEOUT_MS,
                    message
                );

                Sleep(1);
            }
        }

        void startDispatcher()
        {
            checkResult(
                td.start(),
                "TD startup failed"
            );
        }

        // Waits until all expected requests and responses
        // have been processed.
        void finishProcessing(
            uint64_t requestCount,
            uint64_t sentCount,
            uint64_t skippedCount,
            std::size_t workerCount,
            uint64_t expectedAssignBytes)
        {
            waitUntil(
                [&]()
                {
                    const TwrStatistics wr =
                        twr.getStatistics();

                    const DispatcherStatistics dispatch =
                        td.getStatistics();

                    const ResponseThreadStatistics output =
                        to.getStatistics();

                    check(
                        dispatch.running &&
                        output.running,
                        "A system thread stopped unexpectedly"
                    );

                    return
                        dispatch.successfulAssignments ==
                        requestCount &&

                        wr.acceptedResults ==
                        requestCount &&

                        wr.releasedWorkers ==
                        requestCount &&

                        output.sentResponses ==
                        sentCount &&

                        output.skippedResponses ==
                        skippedCount &&

                        workers.getFreeWorkerCount() ==
                        workerCount &&

                        requests.getResponseQueueSize() ==
                        0;
                },
                "Complete request processing timed out"
            );

            // Stop queue consumers before inspecting semaphores.
            checkResult(
                td.stop(),
                "TD shutdown failed"
            );

            checkResult(
                to.stop(),
                "TO shutdown failed"
            );

            const TurStatistics userStats =
                tur.getStatistics();

            const TwrStatistics workerStats =
                twr.getStatistics();

            const DispatcherStatistics dispatch =
                td.getStatistics();

            const ResponseThreadStatistics output =
                to.getStatistics();

            check(
                userStats.observedRequests ==
                requestCount &&

                userStats.rejectedConnections == 0 &&

                requests.size() == requestCount,
                "Incorrect accepted request count"
            );

            check(
                dispatch.successfulAssignments ==
                requestCount &&

                dispatch.retryCycles == 0 &&

                dispatch.totalBytesSent ==
                expectedAssignBytes,
                "Incorrect dispatcher statistics"
            );

            check(
                workerStats.registeredWorkers ==
                workerCount &&

                workerStats.observedResults ==
                requestCount &&

                workerStats.acceptedResults ==
                requestCount &&

                workerStats.rejectedResults == 0 &&

                workerStats.releasedWorkers ==
                requestCount,
                "Incorrect result processing statistics"
            );

            check(
                output.sentResponses ==
                sentCount &&

                output.skippedResponses ==
                skippedCount &&

                output.failedResponses == 0 &&

                output.lastTransportError == 0 &&

                output.totalBytesSent ==
                sentCount * RESPONSE_BYTES,
                "Incorrect response delivery statistics"
            );

            check(
                sentCount + skippedCount ==
                requestCount,
                "Incorrect response outcome count"
            );

            check(
                requests.getQueueSize(
                    Priority::HIGH) == 0 &&

                requests.getQueueSize(
                    Priority::MEDIUM) == 0 &&

                requests.getQueueSize(
                    Priority::LOW) == 0 &&

                requests.getResponseQueueSize() == 0,
                "Request or response queues are not empty"
            );

            check(
                WaitForSingleObject(
                    requests.getRequestsSemaphore(),
                    0
                ) == WAIT_TIMEOUT,
                "Unexpected request semaphore signal"
            );

            check(
                WaitForSingleObject(
                    requests.getResponsesSemaphore(),
                    0
                ) == WAIT_TIMEOUT,
                "Unexpected response semaphore signal"
            );

            check(
                workers.getActiveWorkerCount() ==
                workerCount &&

                workers.getFreeWorkerCount() ==
                workerCount &&

                workers.getFreeQueueSize() ==
                workerCount,
                "Incorrect final free worker state"
            );

            for (std::size_t i = 0;
                i < workerCount;
                ++i)
            {
                check(
                    WaitForSingleObject(
                        workers.getFreeWorkersSemaphore(),
                        0
                    ) == WAIT_OBJECT_0,
                    "Missing free worker semaphore signal"
                );
            }

            check(
                WaitForSingleObject(
                    workers.getFreeWorkersSemaphore(),
                    0
                ) == WAIT_TIMEOUT,
                "Duplicate free worker semaphore signal"
            );

            check(
                ReleaseSemaphore(
                    workers.getFreeWorkersSemaphore(),
                    static_cast<LONG>(workerCount),
                    nullptr
                ) != FALSE,
                "Free worker semaphore restoration failed"
            );

            checkHealth();
        }

        // Stops the remaining receiver threads.
        void stopReceivers()
        {
            checkResult(
                tur.stop(),
                "TUR shutdown failed"
            );

            handoff.seal();

            checkResult(
                twr.stop(),
                "TWR shutdown failed"
            );

            check(
                !td.getStatistics().running &&

                !to.getStatistics().running &&

                tur.getStatistics().activeUsers == 0 &&

                tur.getStatistics().pendingConnections == 0 &&

                twr.getStatistics().activeWorkers == 0 &&

                workers.getActiveWorkerCount() == 0 &&

                workers.getFreeWorkerCount() == 0 &&

                handoff.isEmpty(),
                "System shutdown retained active resources"
            );

            checkHealth();
        }

        ProcessingSystem(
            const ProcessingSystem&
        ) = delete;

        ProcessingSystem& operator=(
            const ProcessingSystem&
            ) = delete;
    };

    template<typename Payload>
    void sendChecked(
        TcpClient& client,
        const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                client.getSocket(),
                payload,
                bytesSent,
                TEST_TIMEOUT_MS),
            "Message sending failed"
        );

        check(
            bytesSent > 0,
            "No message bytes were sent"
        );
    }

    void connectUser(
        ProcessingSystem& system,
        TcpClient& user,
        std::size_t expectedUserCount)
    {
        checkResult(
            user.connectTo(
                "127.0.0.1",
                system.tur.getPort()),
            "User connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(
            user,
            registration
        );

        system.waitUntil(
            [&]()
            {
                return system.tur
                    .getStatistics()
                    .activeUsers ==
                    expectedUserCount;
            },
            "User registration timed out"
        );
    }

    void connectWorker(
        ProcessingSystem& system,
        TcpClient& worker,
        uint64_t workerId,
        std::size_t expectedWorkerCount)
    {
        checkResult(
            worker.connectTo(
                "127.0.0.1",
                system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;

        registration.workerId =
            workerId;

        sendChecked(
            worker,
            registration
        );

        system.waitUntil(
            [&]()
            {
                return
                    system.workers
                    .getFreeWorkerCount() ==
                    expectedWorkerCount &&

                    system.twr
                    .getStatistics()
                    .registeredWorkers ==
                    expectedWorkerCount;
            },
            "Worker registration timed out"
        );
    }

    void sendRequest(
        TcpClient& user,
        uint64_t clientRequestId,
        Priority priority,
        const uint8_t* data,
        uint32_t size)
    {
        RequestPayload request;

        request.clientRequestId =
            clientRequestId;

        request.priority =
            priority;

        request.data =
            data;

        request.dataSize =
            size;

        sendChecked(
            user,
            request
        );
    }

    RegisteredRequestInfo getRequest(
        ProcessingSystem& system,
        uint64_t lbRequestId)
    {
        RegisteredRequestInfo information;

        check(
            system.requests.getRequest(
                lbRequestId,
                information),
            "Request metadata unavailable"
        );

        return information;
    }

    void checkSummary(
        const ProcessingSummary& summary,
        uint32_t expectedCount,
        uint32_t expectedSum,
        uint8_t expectedMinimum,
        uint8_t expectedMaximum)
    {
        check(
            summary.sampleCount ==
            expectedCount &&

            summary.sum ==
            expectedSum &&

            summary.minimum ==
            expectedMinimum &&

            summary.maximum ==
            expectedMaximum,
            "Incorrect processing summary"
        );
    }

    void receiveAndCheckResponse(
        UserResponseReceiver& receiver,
        uint64_t expectedClientRequestId,
        uint32_t expectedCount,
        uint32_t expectedSum,
        uint8_t expectedMinimum,
        uint8_t expectedMaximum)
    {
        ReceivedUserResponse response;

        checkResult(
            receiver.receive(
                expectedClientRequestId,
                response,
                TEST_TIMEOUT_MS),
            "User RESPONSE reception failed"
        );

        check(
            response.clientRequestId ==
            expectedClientRequestId &&

            response.status ==
            ResponseStatus::SUCCESS &&

            response.resultSize ==
            RequestProcessor::RESULT_SIZE &&

            response.bytesReceived ==
            RESPONSE_BYTES,
            "Incorrect user RESPONSE metadata"
        );

        checkSummary(
            response.summary,
            expectedCount,
            expectedSum,
            expectedMinimum,
            expectedMaximum
        );
    }

    RegisteredRequestInfo checkCompletedRequest(
        ProcessingSystem& system,
        uint64_t lbRequestId,
        uint64_t expectedClientRequestId,
        Priority expectedPriority,
        bool expectedConnected,
        bool expectedResponseSent,
        uint32_t expectedCount,
        uint32_t expectedSum,
        uint8_t expectedMinimum,
        uint8_t expectedMaximum)
    {
        const RegisteredRequestInfo information =
            getRequest(
                system,
                lbRequestId
            );

        check(
            information.lbRequestId ==
            lbRequestId &&

            information.clientRequestId ==
            expectedClientRequestId &&

            information.userSessionId != 0 &&

            information.priority ==
            expectedPriority &&

            information.status ==
            RequestStatus::COMPLETED &&

            information.attemptId == 1 &&

            information.assignedWorkerId != 0 &&

            information.userConnected ==
            expectedConnected &&

            information.responseSent ==
            expectedResponseSent &&

            information.dataSize ==
            expectedCount,
            "Incorrect completed request metadata"
        );

        uint8_t result[
            RequestProcessor::RESULT_SIZE
        ] = {};

            uint32_t bytesCopied = 0;

            check(
                system.requests.copyResultData(
                    lbRequestId,
                    result,
                    sizeof(result),
                    bytesCopied),
                "Stored result copy failed"
            );

            check(
                bytesCopied ==
                RequestProcessor::RESULT_SIZE,
                "Incorrect stored result size"
            );

            ProcessingSummary summary;

            check(
                RequestProcessor::decodeSummary(
                    result,
                    bytesCopied,
                    summary),
                "Stored result decoding failed"
            );

            checkSummary(
                summary,
                expectedCount,
                expectedSum,
                expectedMinimum,
                expectedMaximum
            );

            return information;
    }

    void checkWorkerStatistics(
        const WorkerProcessingStatistics& statistics,
        uint64_t expectedCount)
    {
        check(
            statistics.receivedAssignments ==
            expectedCount &&

            statistics.processedAssignments ==
            expectedCount &&

            statistics.sentResults ==
            expectedCount &&

            statistics.totalBytesSent ==
            expectedCount * RESULT_BYTES &&

            statistics.lastError == 0,
            "Incorrect worker processing statistics"
        );
    }

    void checkNoAdditionalResponse(
        UserResponseReceiver& receiver)
    {
        ReceivedUserResponse response;

        check(
            receiver.receive(
                999999,
                response,
                100
            ) == WSAETIMEDOUT,
            "Unexpected additional RESPONSE"
        );
    }

    void testCompletePriorityCycle()
    {
        constexpr uint32_t HIGH_COUNT = 30;

        constexpr uint32_t MEDIUM_COUNT = 5;

        constexpr uint32_t LOW_COUNT = 1;

        constexpr uint32_t REQUEST_COUNT =
            HIGH_COUNT +
            MEDIUM_COUNT +
            LOW_COUNT;

        ProcessingSystem system;

        TcpClient user;

        TcpClient worker;

        connectUser(
            system,
            user,
            1
        );

        connectWorker(
            system,
            worker,
            7,
            1
        );

        SendLock sendLock;

        WorkerProcessingThread tp(
            worker.getSocket(),
            sendLock.lock
        );

        checkResult(
            tp.start(),
            "TP startup failed"
        );

        // Queue all requests before starting TD.
        for (uint32_t id = 1;
            id <= REQUEST_COUNT;
            ++id)
        {
            Priority priority =
                Priority::LOW;

            if (id <= HIGH_COUNT)
            {
                priority =
                    Priority::HIGH;
            }
            else if (id <=
                HIGH_COUNT + MEDIUM_COUNT)
            {
                priority =
                    Priority::MEDIUM;
            }

            const uint8_t data[] =
            {
                static_cast<uint8_t>(id),
                50,
                100
            };

            sendRequest(
                user,
                id,
                priority,
                data,
                sizeof(data)
            );
        }

        system.waitUntil(
            [&]()
            {
                return system.requests.size() ==
                    REQUEST_COUNT;
            },
            "Priority request registration timed out"
        );

        check(
            system.requests.getQueueSize(
                Priority::HIGH) == HIGH_COUNT &&

            system.requests.getQueueSize(
                Priority::MEDIUM) == MEDIUM_COUNT &&

            system.requests.getQueueSize(
                Priority::LOW) == LOW_COUNT,
            "Incorrect initial priority queues"
        );

        system.startDispatcher();

        UserResponseReceiver receiver(
            user.getSocket()
        );

        // Verify the complete hierarchical 5:1 cycle:
        // 5 HIGH, 1 MEDIUM, repeated five times,
        // followed by 5 HIGH and 1 LOW.
        for (uint32_t group = 0;
            group < 6;
            ++group)
        {
            for (uint32_t index = 1;
                index <= 5;
                ++index)
            {
                const uint32_t id =
                    group * 5 + index;

                receiveAndCheckResponse(
                    receiver,
                    id,
                    3,
                    id + 150,
                    static_cast<uint8_t>(id),
                    100
                );
            }

            const uint32_t lowerPriorityId =
                group < 5
                ? HIGH_COUNT + group + 1
                : REQUEST_COUNT;

            receiveAndCheckResponse(
                receiver,
                lowerPriorityId,
                3,
                lowerPriorityId + 150,
                static_cast<uint8_t>(
                    lowerPriorityId
                    ),
                100
            );
        }

        system.finishProcessing(
            REQUEST_COUNT,
            REQUEST_COUNT,
            0,
            1,
            REQUEST_COUNT *
            (
                Constants::HEADER_SIZE +
                Constants::ASSIGN_FIXED_SIZE +
                3
                )
        );

        for (uint32_t id = 1;
            id <= REQUEST_COUNT;
            ++id)
        {
            Priority priority =
                Priority::LOW;

            if (id <= HIGH_COUNT)
            {
                priority =
                    Priority::HIGH;
            }
            else if (id <=
                HIGH_COUNT + MEDIUM_COUNT)
            {
                priority =
                    Priority::MEDIUM;
            }

            const RegisteredRequestInfo information =
                checkCompletedRequest(
                    system,
                    id,
                    id,
                    priority,
                    true,
                    true,
                    3,
                    id + 150,
                    static_cast<uint8_t>(id),
                    100
                );

            check(
                information.assignedWorkerId == 7,
                "Incorrect assigned worker"
            );
        }

        checkNoAdditionalResponse(
            receiver
        );

        checkResult(
            tp.stop(),
            "TP shutdown failed"
        );

        checkWorkerStatistics(
            tp.getStatistics(),
            REQUEST_COUNT
        );

        const ResponseThreadStatistics output =
            system.to.getStatistics();

        std::cout
            << "       HIGH: " << HIGH_COUNT
            << " | MEDIUM: " << MEDIUM_COUNT
            << " | LOW: " << LOW_COUNT
            << "\n"

            << "       Completed requests: "
            << REQUEST_COUNT << "\n"

            << "       Delivered responses: "
            << output.sentResponses << "\n"

            << "       Total RESPONSE bytes: "
            << output.totalBytesSent << "\n";

        system.stopReceivers();

        std::cout
            << "[PASS] Complete request processing priority cycle test\n";
    }

    void testMultipleUsersAndWorkers()
    {
        constexpr uint32_t ROUNDS = 4;

        constexpr uint32_t REQUEST_COUNT =
            ROUNDS * 2;

        ProcessingSystem system;

        TcpClient firstUser;

        TcpClient secondUser;

        TcpClient firstWorker;

        TcpClient secondWorker;

        connectUser(
            system,
            firstUser,
            1
        );

        connectUser(
            system,
            secondUser,
            2
        );

        connectWorker(
            system,
            firstWorker,
            11,
            1
        );

        connectWorker(
            system,
            secondWorker,
            22,
            2
        );

        SendLock firstLock;

        SendLock secondLock;

        WorkerProcessingThread firstTp(
            firstWorker.getSocket(),
            firstLock.lock
        );

        WorkerProcessingThread secondTp(
            secondWorker.getSocket(),
            secondLock.lock
        );

        checkResult(
            firstTp.start(),
            "First TP startup failed"
        );

        checkResult(
            secondTp.start(),
            "Second TP startup failed"
        );

        system.startDispatcher();

        UserResponseReceiver firstReceiver(
            firstUser.getSocket()
        );

        UserResponseReceiver secondReceiver(
            secondUser.getSocket()
        );

        uint8_t maximumData[
            Constants::MAX_REQUEST_DATA_SIZE
        ];

        std::memset(
            maximumData,
            255,
            sizeof(maximumData)
        );

        uint64_t expectedAssignBytes = 0;

        const uint64_t assignHeaderBytes =
            Constants::HEADER_SIZE +
            Constants::ASSIGN_FIXED_SIZE;

        for (uint32_t round = 1;
            round <= ROUNDS;
            ++round)
        {
            const uint8_t firstData[] =
            {
                static_cast<uint8_t>(round),
                30,
                60
            };

            const uint8_t secondData[] =
            {
                static_cast<uint8_t>(round + 10),
                100,
                200
            };

            const bool boundaryRound =
                round == ROUNDS;

            const uint32_t firstSize =
                boundaryRound
                ? 0
                : static_cast<uint32_t>(
                    sizeof(firstData)
                    );

            const uint32_t secondSize =
                boundaryRound
                ? Constants::MAX_REQUEST_DATA_SIZE
                : static_cast<uint32_t>(
                    sizeof(secondData)
                    );

            // Both users use the same client request ID.
            sendRequest(
                firstUser,
                round,
                Priority::HIGH,
                boundaryRound
                ? nullptr
                : firstData,
                firstSize
            );

            // Establish the first LB request ID.
            system.waitUntil(
                [&]()
                {
                    return system.requests.size() ==
                        2 * round - 1;
                },
                "First user request registration timed out"
            );

            sendRequest(
                secondUser,
                round,
                Priority::MEDIUM,
                boundaryRound
                ? maximumData
                : secondData,
                secondSize
            );

            expectedAssignBytes +=
                2 * assignHeaderBytes +
                firstSize +
                secondSize;

            receiveAndCheckResponse(
                firstReceiver,
                round,
                firstSize,
                boundaryRound
                ? 0
                : round + 90,
                boundaryRound
                ? 0
                : static_cast<uint8_t>(round),
                boundaryRound
                ? 0
                : 60
            );

            receiveAndCheckResponse(
                secondReceiver,
                round,
                secondSize,
                boundaryRound
                ? secondSize * 255U
                : round + 310,
                boundaryRound
                ? 255
                : static_cast<uint8_t>(round + 10),
                boundaryRound
                ? 255
                : 200
            );
        }

        system.finishProcessing(
            REQUEST_COUNT,
            REQUEST_COUNT,
            0,
            2,
            expectedAssignBytes
        );

        uint64_t firstSession = 0;

        uint64_t secondSession = 0;

        for (uint32_t round = 1;
            round <= ROUNDS;
            ++round)
        {
            const bool boundaryRound =
                round == ROUNDS;

            const RegisteredRequestInfo first =
                checkCompletedRequest(
                    system,
                    2 * round - 1,
                    round,
                    Priority::HIGH,
                    true,
                    true,
                    boundaryRound ? 0 : 3,
                    boundaryRound
                    ? 0
                    : round + 90,
                    boundaryRound
                    ? 0
                    : static_cast<uint8_t>(round),
                    boundaryRound ? 0 : 60
                );

            const RegisteredRequestInfo second =
                checkCompletedRequest(
                    system,
                    2 * round,
                    round,
                    Priority::MEDIUM,
                    true,
                    true,
                    boundaryRound
                    ? Constants::MAX_REQUEST_DATA_SIZE
                    : 3,
                    boundaryRound
                    ? Constants::MAX_REQUEST_DATA_SIZE *
                    255U
                    : round + 310,
                    boundaryRound
                    ? 255
                    : static_cast<uint8_t>(round + 10),
                    boundaryRound ? 255 : 200
                );

            if (round == 1)
            {
                firstSession =
                    first.userSessionId;

                secondSession =
                    second.userSessionId;
            }

            check(
                first.userSessionId ==
                firstSession &&

                second.userSessionId ==
                secondSession &&

                firstSession != secondSession,
                "User session routing mismatch"
            );

            check(
                (first.assignedWorkerId == 11 ||
                    first.assignedWorkerId == 22) &&

                (second.assignedWorkerId == 11 ||
                    second.assignedWorkerId == 22),
                "Unknown assigned worker"
            );
        }

        checkNoAdditionalResponse(
            firstReceiver
        );

        checkNoAdditionalResponse(
            secondReceiver
        );

        checkResult(
            firstTp.stop(),
            "First TP shutdown failed"
        );

        checkResult(
            secondTp.stop(),
            "Second TP shutdown failed"
        );

        const WorkerProcessingStatistics firstStats =
            firstTp.getStatistics();

        const WorkerProcessingStatistics secondStats =
            secondTp.getStatistics();

        check(
            firstStats.sentResults > 0 &&

            secondStats.sentResults > 0 &&

            firstStats.sentResults +
            secondStats.sentResults ==
            REQUEST_COUNT,
            "Incorrect worker distribution"
        );

        checkWorkerStatistics(
            firstStats,
            firstStats.sentResults
        );

        checkWorkerStatistics(
            secondStats,
            secondStats.sentResults
        );

        std::cout
            << "       Active user sessions: 2\n"
            << "       Registered workers: 2\n"

            << "       Worker 11 results: "
            << firstStats.sentResults << "\n"

            << "       Worker 22 results: "
            << secondStats.sentResults << "\n"

            << "       Delivered responses: "
            << REQUEST_COUNT << "\n"

            << "       Maximum request data: "
            << Constants::MAX_REQUEST_DATA_SIZE
            << " bytes\n"

            << "       Total RESPONSE bytes: "
            << system.to.getStatistics()
            .totalBytesSent << "\n";

        system.stopReceivers();

        std::cout
            << "[PASS] Multiple users and workers processing test\n";
    }

    void testDisconnectedUserAndReconnect()
    {
        ProcessingSystem system;

        TcpClient oldUser;

        TcpClient newUser;

        TcpClient worker;

        connectUser(
            system,
            oldUser,
            1
        );

        connectWorker(
            system,
            worker,
            7,
            1
        );

        SendLock sendLock;

        WorkerProcessingThread tp(
            worker.getSocket(),
            sendLock.lock
        );

        checkResult(
            tp.start(),
            "TP startup failed"
        );

        const uint8_t oldData[] =
        {
            10, 20, 30
        };

        const uint8_t newData[] =
        {
            40, 50, 60
        };

        // Queue a request without starting TD.
        sendRequest(
            oldUser,
            1,
            Priority::HIGH,
            oldData,
            sizeof(oldData)
        );

        system.waitUntil(
            [&]()
            {
                return system.requests.size() == 1;
            },
            "Old user request registration timed out"
        );

        const RegisteredRequestInfo oldRequest =
            getRequest(
                system,
                1
            );

        check(
            oldRequest.status ==
            RequestStatus::QUEUED &&

            oldRequest.userConnected,
            "Incorrect old user request state"
        );

        // Disconnect before request processing begins.
        checkResult(
            oldUser.disconnect(),
            "Old user disconnect failed"
        );

        system.waitUntil(
            [&]()
            {
                const RegisteredRequestInfo information =
                    getRequest(
                        system,
                        1
                    );

                return
                    system.tur.getStatistics()
                    .activeUsers == 0 &&

                    !information.userConnected;
            },
            "Old user session invalidation timed out"
        );

        // Register a new session with the same client request ID.
        connectUser(
            system,
            newUser,
            1
        );

        sendRequest(
            newUser,
            1,
            Priority::HIGH,
            newData,
            sizeof(newData)
        );

        system.waitUntil(
            [&]()
            {
                return system.requests.size() == 2;
            },
            "New user request registration timed out"
        );

        const RegisteredRequestInfo newRequest =
            getRequest(
                system,
                2
            );

        check(
            oldRequest.userSessionId !=
            newRequest.userSessionId,
            "User session identifier was reused"
        );

        system.startDispatcher();

        UserResponseReceiver receiver(
            newUser.getSocket()
        );

        receiveAndCheckResponse(
            receiver,
            1,
            3,
            150,
            40,
            60
        );

        system.finishProcessing(
            2,
            1,
            1,
            1,
            2 *
            (
                Constants::HEADER_SIZE +
                Constants::ASSIGN_FIXED_SIZE +
                3
                )
        );

        const RegisteredRequestInfo oldCompleted =
            checkCompletedRequest(
                system,
                1,
                1,
                Priority::HIGH,
                false,
                false,
                3,
                60,
                10,
                30
            );

        const RegisteredRequestInfo newCompleted =
            checkCompletedRequest(
                system,
                2,
                1,
                Priority::HIGH,
                true,
                true,
                3,
                150,
                40,
                60
            );

        check(
            oldCompleted.userSessionId ==
            oldRequest.userSessionId &&

            newCompleted.userSessionId ==
            newRequest.userSessionId &&

            oldCompleted.assignedWorkerId == 7 &&

            newCompleted.assignedWorkerId == 7,
            "Incorrect completed session metadata"
        );

        checkNoAdditionalResponse(
            receiver
        );

        checkResult(
            tp.stop(),
            "TP shutdown failed"
        );

        checkWorkerStatistics(
            tp.getStatistics(),
            2
        );

        const ResponseThreadStatistics output =
            system.to.getStatistics();

        std::cout
            << "       Old user session: "
            << oldCompleted.userSessionId << "\n"

            << "       New user session: "
            << newCompleted.userSessionId << "\n"

            << "       Completed requests: 2\n"

            << "       Sent responses: "
            << output.sentResponses << "\n"

            << "       Skipped responses: "
            << output.skippedResponses << "\n";

        system.stopReceivers();

        std::cout
            << "[PASS] Complete disconnected user and reconnect test\n";
    }
}

// Runs all complete request processing integration tests.
void runRequestProcessingIntegrationTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testCompletePriorityCycle();

    testMultipleUsersAndWorkers();

    testDisconnectedUserAndReconnect();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All request processing integration tests passed.\n";
}