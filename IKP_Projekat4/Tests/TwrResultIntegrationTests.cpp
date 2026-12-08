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
#include "WorkerProcessingThread.h"
#include "RequestProcessor.h"
#include "RequestRegistry.h"
#include "WorkerRegistry.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 10000;

    constexpr uint64_t WORKER_ID = 7;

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
            "No message bytes sent"
        );
    }

    struct ResultSystem
    {
        RequestRegistry requests;

        WorkerRegistry workers;

        ConnectionHandoff handoff;

        TurReceiver tur;

        TwrReceiver twr;

        DispatcherThread td;

        ResultSystem()
            : tur(
                handoff,
                requests
            ),
            twr(
                handoff,
                workers,
                requests
            ),
            td(
                requests,
                workers
            )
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
        }

        void checkHealth()
        {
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
                requests.getFatalError(),
                "Request Registry internal error"
            );

            checkResult(
                workers.getFatalError(),
                "Worker Registry internal error"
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

        void stop()
        {
            checkResult(
                td.stop(),
                "TD shutdown failed"
            );

            checkResult(
                tur.stop(),
                "TUR shutdown failed"
            );

            handoff.seal();

            checkResult(
                twr.stop(),
                "TWR shutdown failed"
            );

            checkHealth();

            check(
                handoff.isEmpty() &&

                workers.getActiveWorkerCount() == 0 &&

                workers.getFreeWorkerCount() == 0 &&

                twr.getStatistics().activeWorkers == 0,
                "System shutdown retained active resources"
            );
        }

        ResultSystem(const ResultSystem&) = delete;

        ResultSystem& operator=(
            const ResultSystem&
            ) = delete;
    };

    void connectUser(
        ResultSystem& system,
        TcpClient& user)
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
                    .activeUsers == 1;
            },
            "User registration timed out"
        );
    }

    void connectWorker(
        ResultSystem& system,
        TcpClient& worker)
    {
        checkResult(
            worker.connectTo(
                "127.0.0.1",
                system.tur.getPort()),
            "Worker connection failed"
        );

        RegisterWrPayload registration;

        registration.workerId =
            WORKER_ID;

        sendChecked(
            worker,
            registration
        );

        system.waitUntil(
            [&]()
            {
                return
                    system.workers
                    .getFreeWorkerCount() == 1 &&

                    system.twr
                    .getStatistics()
                    .registeredWorkers == 1;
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
        ResultSystem& system,
        uint64_t requestId)
    {
        RegisteredRequestInfo information;

        check(
            system.requests.getRequest(
                requestId,
                information),
            "Request metadata unavailable"
        );

        return information;
    }

    WorkerEntry getWorker(
        ResultSystem& system)
    {
        WorkerEntry worker;

        check(
            system.workers.getWorker(
                WORKER_ID,
                worker),
            "Worker metadata unavailable"
        );

        return worker;
    }

    void checkEmptyRequestQueues(
        ResultSystem& system)
    {
        check(
            system.requests.getQueueSize(
                Priority::HIGH) == 0 &&

            system.requests.getQueueSize(
                Priority::MEDIUM) == 0 &&

            system.requests.getQueueSize(
                Priority::LOW) == 0,
            "Request queues are not empty"
        );

        check(
            WaitForSingleObject(
                system.requests.getRequestsSemaphore(),
                0
            ) == WAIT_TIMEOUT,
            "Unexpected request semaphore signal"
        );
    }

    void checkCompletedRequest(
        ResultSystem& system,
        uint64_t id,
        const uint8_t* expected,
        uint32_t expectedSize)
    {
        const RegisteredRequestInfo information =
            getRequest(
                system,
                id
            );

        check(
            information.status ==
            RequestStatus::COMPLETED &&

            information.assignedWorkerId ==
            WORKER_ID &&

            information.attemptId == 1 &&

            !information.responseSent,
            "Incorrect completed request state"
        );

        uint8_t output[
            Constants::MAX_RESULT_DATA_SIZE
        ] = {};

            uint32_t bytesCopied = 0;

            check(
                system.requests.copyResultData(
                    id,
                    output,
                    sizeof(output),
                    bytesCopied),
                "Completed result copy failed"
            );

            check(
                bytesCopied == expectedSize &&

                std::memcmp(
                    output,
                    expected,
                    expectedSize
                ) == 0,
                "Incorrect stored result data"
            );
    }

    struct AssignmentIdentity
    {
        uint64_t requestId = 0;

        uint64_t attemptId = 0;

        Priority priority = Priority::LOW;
    };

    AssignmentIdentity receiveAssignment(
        ResultSystem& system,
        TcpClient& worker,
        MessageReceiver& receiver)
    {
        system.waitUntil(
            [&]()
            {
                int socketError = 0;

                const ReceiveStatus status =
                    receiver.receive(
                        worker.getSocket(),
                        socketError
                    );

                if (status ==
                    ReceiveStatus::MessageReady)
                {
                    return true;
                }

                check(
                    status ==
                    ReceiveStatus::WouldBlock,
                    "ASSIGN reception failed"
                );

                return false;
            },
            "ASSIGN reception timed out"
        );

        MessageHeader header = {};

        const uint8_t* data = nullptr;

        check(
            receiver.getMessage(
                header,
                data),
            "ASSIGN header unavailable"
        );

        check(
            header.type ==
            MessageType::ASSIGN,
            "Unexpected message received"
        );

        AssignPayload assignment;

        check(
            PayloadCodec::deserializeAssign(
                data,
                header.length,
                assignment),
            "ASSIGN deserialization failed"
        );

        AssignmentIdentity identity;

        identity.requestId =
            assignment.lbRequestId;

        identity.attemptId =
            assignment.attemptId;

        identity.priority =
            assignment.priority;

        check(
            receiver.consumeMessage(),
            "ASSIGN consumption failed"
        );

        return identity;
    }

    void sendResult(
        TcpClient& worker,
        uint64_t requestId,
        uint64_t attemptId,
        const uint8_t* data,
        uint32_t size)
    {
        ResultPayload result;

        result.lbRequestId =
            requestId;

        result.attemptId =
            attemptId;

        result.result =
            data;

        result.resultSize =
            size;

        sendChecked(
            worker,
            result
        );
    }

    void waitForRejectedResults(
        ResultSystem& system,
        uint64_t count)
    {
        system.waitUntil(
            [&]()
            {
                return system.twr
                    .getStatistics()
                    .rejectedResults == count;
            },
            "Rejected RESULT counter timed out"
        );
    }

    void testResultValidationAndWorkerRelease()
    {
        ResultSystem system;

        TcpClient user;

        TcpClient worker;

        connectUser(
            system,
            user
        );

        connectWorker(
            system,
            worker
        );

        const uint8_t requestData[] =
        {
            10, 20, 30
        };

        sendRequest(
            user,
            101,
            Priority::HIGH,
            requestData,
            sizeof(requestData)
        );

        sendRequest(
            user,
            102,
            Priority::MEDIUM,
            requestData,
            sizeof(requestData)
        );

        system.waitUntil(
            [&]()
            {
                return system.requests.size() == 2;
            },
            "Request registration timed out"
        );

        const uint8_t firstResult[] =
        {
            1, 2, 3
        };

        const uint8_t secondResult[] =
        {
            4, 5, 6
        };

        const uint8_t invalidData[] =
        {
            90, 90, 90
        };

        // A free worker cannot complete a queued request.
        sendResult(
            worker,
            1,
            1,
            invalidData,
            sizeof(invalidData)
        );

        waitForRejectedResults(
            system,
            1
        );

        check(
            getWorker(system).status ==
            WorkerStatus::FREE &&

            getRequest(system, 1).status ==
            RequestStatus::QUEUED &&

            system.workers.getFreeWorkerCount() == 1,
            "Unsolicited RESULT changed registry state"
        );

        system.startDispatcher();

        MessageReceiver receiver;

        const AssignmentIdentity first =
            receiveAssignment(
                system,
                worker,
                receiver
            );

        check(
            first.requestId == 1 &&
            first.attemptId == 1 &&
            first.priority == Priority::HIGH,
            "Incorrect first assignment"
        );

        const WorkerEntry firstReservation =
            getWorker(system);

        check(
            firstReservation.status ==
            WorkerStatus::BUSY &&

            firstReservation.currentRequestId ==
            first.requestId &&

            firstReservation.currentReservationId != 0,
            "Incorrect first worker reservation"
        );

        // Reject a mismatched attempt.
        sendResult(
            worker,
            first.requestId,
            first.attemptId + 1,
            invalidData,
            sizeof(invalidData)
        );

        waitForRejectedResults(
            system,
            2
        );

        // Reject a result for another request.
        sendResult(
            worker,
            2,
            1,
            invalidData,
            sizeof(invalidData)
        );

        waitForRejectedResults(
            system,
            3
        );

        check(
            getRequest(system, 1).status ==
            RequestStatus::IN_PROGRESS &&

            getWorker(system).status ==
            WorkerStatus::BUSY &&

            system.workers.getFreeWorkerCount() == 0 &&

            system.twr
            .getStatistics()
            .releasedWorkers == 0,
            "Rejected RESULT released a busy worker"
        );

        // Complete the first request.
        sendResult(
            worker,
            first.requestId,
            first.attemptId,
            firstResult,
            sizeof(firstResult)
        );

        // The same worker receives the next assignment.
        const AssignmentIdentity second =
            receiveAssignment(
                system,
                worker,
                receiver
            );

        check(
            second.requestId == 2 &&
            second.attemptId == 1 &&
            second.priority == Priority::MEDIUM,
            "Incorrect second assignment"
        );

        system.waitUntil(
            [&]()
            {
                const TwrStatistics statistics =
                    system.twr.getStatistics();

                return
                    statistics.acceptedResults == 1 &&
                    statistics.releasedWorkers == 1;
            },
            "First RESULT completion timed out"
        );

        checkCompletedRequest(
            system,
            first.requestId,
            firstResult,
            sizeof(firstResult)
        );

        const WorkerEntry secondReservation =
            getWorker(system);

        check(
            secondReservation.status ==
            WorkerStatus::BUSY &&

            secondReservation.currentRequestId ==
            second.requestId &&

            secondReservation.sessionId ==
            firstReservation.sessionId &&

            secondReservation.currentReservationId !=
            firstReservation.currentReservationId,
            "Incorrect second worker reservation"
        );

        // Reject a duplicate result while the worker
        // is already processing another request.
        sendResult(
            worker,
            first.requestId,
            first.attemptId,
            invalidData,
            sizeof(invalidData)
        );

        waitForRejectedResults(
            system,
            4
        );

        check(
            getWorker(system).currentReservationId ==
            secondReservation.currentReservationId &&

            getRequest(system, 2).status ==
            RequestStatus::IN_PROGRESS,
            "Duplicate RESULT affected the new assignment"
        );

        checkCompletedRequest(
            system,
            first.requestId,
            firstResult,
            sizeof(firstResult)
        );

        // Complete the second request.
        sendResult(
            worker,
            second.requestId,
            second.attemptId,
            secondResult,
            sizeof(secondResult)
        );

        system.waitUntil(
            [&]()
            {
                const TwrStatistics statistics =
                    system.twr.getStatistics();

                return
                    statistics.acceptedResults == 2 &&
                    statistics.releasedWorkers == 2 &&

                    system.workers
                    .getFreeWorkerCount() == 1;
            },
            "Second RESULT completion timed out"
        );

        // Reject another duplicate while the worker is free.
        sendResult(
            worker,
            second.requestId,
            second.attemptId,
            invalidData,
            sizeof(invalidData)
        );

        waitForRejectedResults(
            system,
            5
        );

        checkCompletedRequest(
            system,
            second.requestId,
            secondResult,
            sizeof(secondResult)
        );

        const WorkerEntry finalWorker =
            getWorker(system);

        check(
            finalWorker.status ==
            WorkerStatus::FREE &&

            finalWorker.currentRequestId == 0 &&

            finalWorker.currentReservationId == 0 &&

            system.workers.getFreeWorkerCount() == 1 &&

            system.workers.getFreeQueueSize() == 1,
            "Incorrect final worker state"
        );

        const TwrStatistics statistics =
            system.twr.getStatistics();

        check(
            statistics.observedResults == 7 &&
            statistics.acceptedResults == 2 &&
            statistics.rejectedResults == 5 &&
            statistics.releasedWorkers == 2 &&
            statistics.lastError == 0,
            "Incorrect RESULT counters"
        );

        checkEmptyRequestQueues(system);

        checkResult(
            system.td.stop(),
            "TD shutdown failed"
        );

        // Verify the free worker semaphore when quiescent.
        check(
            WaitForSingleObject(
                system.workers.getFreeWorkersSemaphore(),
                0
            ) == WAIT_OBJECT_0,
            "Missing free worker signal"
        );

        check(
            WaitForSingleObject(
                system.workers.getFreeWorkersSemaphore(),
                0
            ) == WAIT_TIMEOUT,
            "Duplicate free worker signal"
        );

        check(
            ReleaseSemaphore(
                system.workers.getFreeWorkersSemaphore(),
                1,
                nullptr
            ) != FALSE,
            "Free worker signal restoration failed"
        );

        check(
            system.td.getStatistics()
            .successfulAssignments == 2,
            "Incorrect dispatcher assignment count"
        );

        std::cout
            << "       Observed results: "
            << statistics.observedResults << "\n"

            << "       Accepted results: "
            << statistics.acceptedResults << "\n"

            << "       Rejected results: "
            << statistics.rejectedResults << "\n"

            << "       Released workers: "
            << statistics.releasedWorkers << "\n";

        system.stop();

        std::cout
            << "[PASS] TWR result validation and worker release test\n";
    }

    void testAutomaticWorkerReuse()
    {
        constexpr uint32_t REQUEST_COUNT = 6;

        ResultSystem system;

        TcpClient user;

        TcpClient worker;

        connectUser(
            system,
            user
        );

        connectWorker(
            system,
            worker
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

        // Queue requests before starting TD.
        for (uint32_t i = 1;
            i <= REQUEST_COUNT;
            ++i)
        {
            const uint8_t data[] =
            {
                static_cast<uint8_t>(i),
                20,
                30
            };

            sendRequest(
                user,
                i,
                Priority::HIGH,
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
            "Request registration timed out"
        );

        system.startDispatcher();

        system.waitUntil(
            [&]()
            {
                const TwrStatistics twr =
                    system.twr.getStatistics();

                const WorkerProcessingStatistics wr =
                    tp.getStatistics();

                checkResult(
                    wr.lastError,
                    "TP processing failed"
                );

                return
                    twr.acceptedResults ==
                    REQUEST_COUNT &&

                    twr.releasedWorkers ==
                    REQUEST_COUNT &&

                    wr.sentResults ==
                    REQUEST_COUNT &&

                    system.td.getStatistics()
                    .successfulAssignments ==
                    REQUEST_COUNT;
            },
            "Automatic request processing timed out"
        );

        // Check all independently stored processing results.
        for (uint32_t i = 1;
            i <= REQUEST_COUNT;
            ++i)
        {
            const RegisteredRequestInfo information =
                getRequest(
                    system,
                    i
                );

            check(
                information.clientRequestId == i &&

                information.status ==
                RequestStatus::COMPLETED &&

                information.attemptId == 1 &&

                information.assignedWorkerId ==
                WORKER_ID &&

                !information.responseSent,
                "Incorrect automatic completion state"
            );

            uint8_t output[
                RequestProcessor::RESULT_SIZE
            ] = {};

                uint32_t bytesCopied = 0;

                check(
                    system.requests.copyResultData(
                        i,
                        output,
                        sizeof(output),
                        bytesCopied),
                    "Automatic result copy failed"
                );

                ProcessingSummary summary;

                check(
                    RequestProcessor::decodeSummary(
                        output,
                        bytesCopied,
                        summary),
                    "Automatic result decoding failed"
                );

                check(
                    summary.sampleCount == 3 &&
                    summary.sum == i + 50 &&
                    summary.minimum == i &&
                    summary.maximum == 30,
                    "Incorrect automatic processing result"
                );
        }

        const TwrStatistics twr =
            system.twr.getStatistics();

        const WorkerProcessingStatistics wr =
            tp.getStatistics();

        check(
            twr.observedResults == REQUEST_COUNT &&
            twr.acceptedResults == REQUEST_COUNT &&
            twr.rejectedResults == 0 &&
            twr.releasedWorkers == REQUEST_COUNT &&
            twr.registeredWorkers == 1,
            "Incorrect automatic result statistics"
        );

        check(
            wr.receivedAssignments == REQUEST_COUNT &&
            wr.processedAssignments == REQUEST_COUNT &&
            wr.sentResults == REQUEST_COUNT &&

            wr.totalBytesSent ==
            REQUEST_COUNT *
            (
                Constants::HEADER_SIZE +
                Constants::RESULT_FIXED_SIZE +
                RequestProcessor::RESULT_SIZE
                ),
            "Incorrect TP statistics"
        );

        check(
            getWorker(system).status ==
            WorkerStatus::FREE &&

            system.workers.getFreeWorkerCount() == 1 &&

            system.workers.getFreeQueueSize() == 1,
            "Worker did not return to the free queue"
        );

        checkEmptyRequestQueues(system);

        checkResult(
            tp.stop(),
            "TP shutdown failed"
        );

        std::cout
            << "       Registered workers: "
            << twr.registeredWorkers << "\n"

            << "       Completed requests: "
            << twr.acceptedResults << "\n"

            << "       Worker releases: "
            << twr.releasedWorkers << "\n"

            << "       RESULT bytes: "
            << wr.totalBytesSent << "\n";

        system.stop();

        std::cout
            << "[PASS] Automatic worker reuse integration test\n";
    }

    void testInvalidRequestRegistry()
    {
        RequestRegistry requests(0);

        WorkerRegistry workers;

        ConnectionHandoff handoff;

        TwrReceiver twr(
            handoff,
            workers,
            requests
        );

        check(
            twr.start() == WSAEINVAL,
            "TWR accepted an invalid Request Registry"
        );

        check(
            twr.getStatistics().activeWorkers == 0,
            "Invalid TWR retained active workers"
        );

        checkResult(
            twr.stop(),
            "Invalid TWR cleanup failed"
        );

        std::cout
            << "[PASS] TWR invalid completion registry test\n";
    }
}

// Runs all TWR result integration tests.
void runTwrResultIntegrationTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testResultValidationAndWorkerRelease();

    testAutomaticWorkerReuse();

    testInvalidRequestRegistry();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All TWR result integration tests passed.\n";
}