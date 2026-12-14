#include <winsock2.h>
#include <Windows.h>
#include <iostream>
#include <iomanip>
#include <cstdlib>
#include <new>

#include "StressWorkload.h"
#include "ShutdownCoordinator.h"
#include "WorkerRecoveryHandler.h"
#include "WorkerProcessingThread.h"
#include "WorkerHeartbeatThread.h"
#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;
    constexpr DWORD ADMISSION_TIMEOUT_MS = 30000;
    constexpr DWORD WORKLOAD_TIMEOUT_MS = 120000;

    using namespace StressWorkload;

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

    // Provides high-resolution workload measurements.
    class PerformanceTimer
    {
    public:
        PerformanceTimer()
        {
            check(
                QueryPerformanceFrequency(&frequency_) != FALSE &&
                frequency_.QuadPart > 0,
                "Performance timer initialization failed"
            );

            started_ = capture();
        }

        double elapsedMs() const
        {
            return elapsedBetween(started_, capture());
        }

        LONGLONG getStart() const noexcept
        {
            return started_;
        }

        static LONGLONG capture()
        {
            LARGE_INTEGER counter = {};

            check(
                QueryPerformanceCounter(&counter) != FALSE,
                "Performance counter retrieval failed"
            );

            return counter.QuadPart;
        }

        double elapsedBetween(LONGLONG start, LONGLONG end) const
        {
            check(end >= start, "Invalid performance timestamps");

            return static_cast<double>(end - start) * 1000.0 /
                static_cast<double>(frequency_.QuadPart);
        }

    private:
        LARGE_INTEGER frequency_ = {};
        LONGLONG started_ = 0;
    };

    template<typename Predicate>
    void waitUntil(
        Predicate predicate,
        const char* message,
        DWORD timeoutMs = TEST_TIMEOUT_MS)
    {
        const uint64_t started = GetTickCount64();

        while (!predicate())
        {
            check(GetTickCount64() - started < timeoutMs, message);
            Sleep(1);
        }
    }

    template<typename Payload>
    std::size_t sendChecked(TcpClient& client, const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(client.getSocket(), payload, bytesSent),
            "Message transmission failed"
        );

        check(bytesSent > 0, "Empty message transmission");

        return bytesSent;
    }

    void buildResponse(
        uint64_t requestId,
        uint8_t(&resultData)[RequestProcessor::RESULT_SIZE],
        ResponsePayload& response)
    {
        uint8_t data[DATA_SIZE] = {};
        RequestPayload request;

        check(makeRequest(requestId, data, request), "Request generation failed");

        AssignPayload assignment;

        assignment.lbRequestId = requestId;
        assignment.attemptId = 1;
        assignment.priority = request.priority;
        assignment.dataSize = request.dataSize;
        assignment.data = request.data;

        ResultPayload result;

        check(
            RequestProcessor::processAssignment(
                assignment, resultData, sizeof(resultData), result),
            "Request processing failed"
        );

        response.clientRequestId = requestId;
        response.status = ResponseStatus::SUCCESS;
        response.resultSize = result.resultSize;
        response.result = resultData;
    }

    void testWorkloadGeneration()
    {
        PriorityCounts counts;

        for (uint64_t id = 1; id <= MAX_REQUESTS; ++id)
        {
            uint8_t data[DATA_SIZE] = {};
            RequestPayload request;

            check(makeRequest(id, data, request), "Workload generation failed");

            check(
                request.clientRequestId == id &&
                request.dataSize == DATA_SIZE &&
                request.data == data,
                "Incorrect generated request"
            );

            const ProcessingSummary expected = getExpectedSummary(id);

            uint32_t sum = 0;

            for (std::size_t i = 0; i < DATA_SIZE; ++i)
            {
                sum += data[i];
            }

            check(
                expected.sampleCount == DATA_SIZE &&
                expected.sum == sum &&
                expected.minimum == data[0] &&
                expected.maximum == data[DATA_SIZE - 1],
                "Incorrect expected result"
            );

            counts.add(request.priority);
        }

        check(
            counts.total() == 10000 &&
            counts.high == 5000 &&
            counts.medium == 3000 &&
            counts.low == 2000,
            "Incorrect workload priority distribution"
        );

        uint8_t invalidData[DATA_SIZE] = {};
        RequestPayload invalidRequest;

        check(
            !makeRequest(0, invalidData, invalidRequest) &&
            !makeRequest(MAX_REQUESTS + 1, invalidData, invalidRequest),
            "Invalid request identifier accepted"
        );

        std::cout
            << "       Generated requests: " << counts.total() << "\n"
            << "       HIGH requests: " << counts.high << "\n"
            << "       MEDIUM requests: " << counts.medium << "\n"
            << "       LOW requests: " << counts.low << "\n"
            << "[PASS] Stress workload generation test\n";
    }

    void testResponseValidation()
    {
        uint8_t firstData[RequestProcessor::RESULT_SIZE] = {};
        uint8_t secondData[RequestProcessor::RESULT_SIZE] = {};

        ResponsePayload first;
        ResponsePayload second;

        buildResponse(1, firstData, first);
        buildResponse(2, secondData, second);

        ResponseTracker tracker(2);

        check(
            tracker.isValid() &&
            !tracker.isComplete() &&
            tracker.getMissingCount() == 2,
            "Incorrect initial tracker state"
        );

        check(
            tracker.accept(second) == ValidationStatus::Accepted &&
            tracker.getMissingCount() == 1 &&
            tracker.accept(first) == ValidationStatus::Accepted &&
            tracker.isComplete(),
            "Out-of-order response validation failed"
        );

        check(
            tracker.getCounts().high == 1 &&
            tracker.getCounts().medium == 1 &&
            tracker.getCounts().low == 0,
            "Incorrect response priority counters"
        );

        ResponseTracker duplicateTracker(2);

        check(
            duplicateTracker.accept(first) == ValidationStatus::Accepted &&
            duplicateTracker.accept(first) == ValidationStatus::Duplicate &&
            duplicateTracker.getDuplicateCount() == 1 &&
            duplicateTracker.getMissingCount() == 1 &&
            !duplicateTracker.isComplete(),
            "Duplicate response was not detected"
        );

        ResponseTracker invalidTracker(2);

        ResponsePayload wrongId = first;
        wrongId.clientRequestId = 3;

        ResponsePayload wrongResult = second;
        wrongResult.clientRequestId = 1;

        ResponsePayload cancelled = first;
        cancelled.status = ResponseStatus::CANCELLED;
        cancelled.resultSize = 0;
        cancelled.result = nullptr;

        check(
            invalidTracker.accept(wrongId) == ValidationStatus::Invalid &&
            invalidTracker.accept(wrongResult) == ValidationStatus::Invalid &&
            invalidTracker.accept(cancelled) == ValidationStatus::Invalid &&
            invalidTracker.getInvalidCount() == 3 &&
            invalidTracker.getMissingCount() == 2 &&
            !invalidTracker.isComplete(),
            "Invalid response was not detected"
        );

        ResponseTracker empty(0);
        ResponseTracker oversized(MAX_REQUESTS + 1);

        check(
            !empty.isValid() &&
            !oversized.isValid() &&
            !empty.isComplete() &&
            !oversized.isComplete(),
            "Invalid tracker capacity accepted"
        );

        std::cout
            << "       Out-of-order responses: ACCEPTED\n"
            << "       Duplicate responses detected: 1\n"
            << "       Invalid responses detected: 3\n"
            << "[PASS] Stress response validation test\n";
    }

    RegisteredRequestInfo readRequest(RequestRegistry& registry, uint64_t id)
    {
        RegisteredRequestInfo information;

        check(registry.getRequest(id, information), "Request metadata unavailable");

        return information;
    }

    void testFirstAssignmentTiming()
    {
        RequestRegistry registry;

        check(registry.isValid(), "Invalid timing test registry");

        uint8_t data[DATA_SIZE] = {};
        RequestPayload request;

        check(makeRequest(1, data, request), "Timing request generation failed");

        const LONGLONG beforeSubmit = PerformanceTimer::capture();

        uint64_t requestId = 0;

        checkResult(
            registry.submit(static_cast<SOCKET>(1000), 1, request, requestId),
            "Timing request submission failed"
        );

        const LONGLONG afterSubmit = PerformanceTimer::capture();

        const RegisteredRequestInfo initial = readRequest(registry, requestId);

        check(
            initial.admittedAtTicks >= beforeSubmit &&
            initial.admittedAtTicks <= afterSubmit &&
            initial.firstAssignedAtTicks == 0 &&
            initial.firstAssignmentOrder == 0,
            "Incorrect initial timing metadata"
        );

        PriorityScheduler scheduler;
        RequestReservation reservation;

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Timing reservation failed"
        );

        checkResult(
            registry.cancelReservation(requestId),
            "Timing reservation cancellation failed"
        );

        const RegisteredRequestInfo unassigned = readRequest(registry, requestId);

        check(
            unassigned.admittedAtTicks == initial.admittedAtTicks &&
            unassigned.firstAssignmentOrder == 0 &&
            unassigned.firstAssignedAtTicks == 0,
            "Reservation modified assignment measurements"
        );

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "First timing reservation failed"
        );

        RequestAssignment assignment;

        checkResult(
            registry.startAssignment(requestId, 7, assignment),
            "First timing assignment failed"
        );

        const RegisteredRequestInfo first = readRequest(registry, requestId);

        check(
            first.attemptId == 1 &&
            first.firstAssignmentOrder == 1 &&
            first.admittedAtTicks == initial.admittedAtTicks &&
            first.firstAssignedAtTicks >= first.admittedAtTicks,
            "Incorrect first assignment measurement"
        );

        checkResult(
            registry.requeueAssignment(requestId, 7, assignment.attemptId),
            "Timing requeue failed"
        );

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Retry timing reservation failed"
        );

        checkResult(
            registry.startAssignment(requestId, 8, assignment),
            "Retry timing assignment failed"
        );

        const RegisteredRequestInfo retry = readRequest(registry, requestId);

        check(
            retry.attemptId == 2 &&
            retry.assignedWorkerId == 8 &&
            retry.admittedAtTicks == first.admittedAtTicks &&
            retry.firstAssignedAtTicks == first.firstAssignedAtTicks &&
            retry.firstAssignmentOrder == first.firstAssignmentOrder,
            "Retry modified original waiting measurements"
        );

        check(makeRequest(2, data, request), "Second timing request generation failed");

        uint64_t secondId = 0;

        checkResult(
            registry.submit(static_cast<SOCKET>(1001), 2, request, secondId),
            "Second timing request submission failed"
        );

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Second timing reservation failed"
        );

        checkResult(
            registry.startAssignment(secondId, 9, assignment),
            "Second timing assignment failed"
        );

        const RegisteredRequestInfo second = readRequest(registry, secondId);

        check(
            second.attemptId == 1 &&
            second.firstAssignmentOrder == 2 &&
            second.firstAssignedAtTicks >= second.admittedAtTicks,
            "Retry consumed a first assignment sequence number"
        );

        RequestCancellationResult cancellation;

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Timing test cleanup failed"
        );

        check(
            cancellation.cancelledInProgress == 2 &&
            registry.getFatalError() == 0,
            "Incorrect timing test cleanup"
        );

        std::cout
            << "       First assignment order: 1\n"
            << "       Retry attempt: 2\n"
            << "       Original timing preserved: YES\n"
            << "       Second request assignment order: 2\n"
            << "[PASS] First assignment timing and retry preservation test\n";
    }

    // Contains measurements for one priority.
    struct WaitingStatistics
    {
        std::size_t count = 0;
        double totalMs = 0.0;
        double maximumMs = 0.0;

        void add(double waitingMs) noexcept
        {
            ++count;
            totalMs += waitingMs;

            if (waitingMs > maximumMs)
            {
                maximumMs = waitingMs;
            }
        }

        double averageMs() const noexcept
        {
            return count > 0
                ? totalMs / static_cast<double>(count)
                : 0.0;
        }
    };

    struct PriorityPerformance
    {
        WaitingStatistics high;
        WaitingStatistics medium;
        WaitingStatistics low;

        std::size_t maxHighRun = 0;
        std::size_t maxMediumRun = 0;

        std::size_t firstMediumOrder = 0;
        std::size_t firstLowOrder = 0;
    };

    std::size_t priorityIndex(Priority priority)
    {
        switch (priority)
        {
        case Priority::HIGH:
            return 0;

        case Priority::MEDIUM:
            return 1;

        case Priority::LOW:
            return 2;

        default:
            check(false, "Invalid measured priority");
            return 0;
        }
    }

    // Reconstructs actual dispatch order after the workload.
    PriorityPerformance measurePriorityPerformance(
        RequestRegistry& registry,
        std::size_t count,
        const PerformanceTimer& timer,
        LONGLONG dispatchStarted,
        LONGLONG workloadFinished)
    {
        check(
            count > 0 && count <= MAX_REQUESTS && count % 10 == 0,
            "Invalid priority measurement workload"
        );

        uint64_t orderedIds[MAX_REQUESTS + 1] = {};

        WaitingStatistics statistics[3];

        std::size_t remaining[3] =
        {
            count / 10 * 5,
            count / 10 * 3,
            count / 10 * 2
        };

        // Collect all original waiting measurements.
        for (uint64_t id = 1; id <= count; ++id)
        {
            const RegisteredRequestInfo information = readRequest(registry, id);

            check(
                information.lbRequestId == id &&
                information.clientRequestId == id &&
                information.priority == getPriority(id) &&
                information.status == RequestStatus::COMPLETED &&
                information.responseSent &&
                information.attemptId == 1,
                "Incorrect measured request metadata"
            );

            check(
                information.admittedAtTicks >= timer.getStart() &&
                information.admittedAtTicks <= dispatchStarted &&
                information.firstAssignedAtTicks >= dispatchStarted &&
                information.firstAssignedAtTicks >= information.admittedAtTicks &&
                information.firstAssignedAtTicks <= workloadFinished,
                "Incorrect request waiting timestamps"
            );

            const uint64_t order = information.firstAssignmentOrder;

            check(
                order > 0 && order <= count,
                "Invalid assignment sequence number"
            );

            check(orderedIds[order] == 0, "Duplicate assignment sequence number");

            orderedIds[order] = id;

            const double waitingMs = timer.elapsedBetween(
                information.admittedAtTicks,
                information.firstAssignedAtTicks
            );

            statistics[priorityIndex(information.priority)].add(waitingMs);
        }

        PriorityPerformance performance;

        performance.high = statistics[0];
        performance.medium = statistics[1];
        performance.low = statistics[2];

        uint64_t lastId[3] = {};

        std::size_t highRun = 0;
        std::size_t mediumRun = 0;

        // Independent reference model for the fixed initial backlog.
        for (std::size_t order = 1; order <= count; ++order)
        {
            const uint64_t id = orderedIds[order];

            check(id != 0, "Missing assignment sequence number");

            const std::size_t actual = priorityIndex(getPriority(id));

            const bool highPending = remaining[0] > 0;
            const bool mediumPending = remaining[1] > 0;
            const bool lowPending = remaining[2] > 0;

            const bool lowerPending = mediumPending || lowPending;

            std::size_t expected = 2;

            if (highPending && (!lowerPending || highRun < 5))
            {
                expected = 0;
            }
            else if (mediumPending && (!lowPending || mediumRun < 5))
            {
                expected = 1;
            }

            if (actual != expected)
            {
                std::cerr
                    << "       Assignment order: " << order << "\n"
                    << "       Expected priority index: " << expected << "\n"
                    << "       Actual priority index: " << actual << "\n";
            }

            check(
                actual == expected,
                "Hierarchical 5-to-1 scheduling violation"
            );

            check(
                remaining[actual] > 0 && id > lastId[actual],
                "Priority FIFO ordering violation"
            );

            lastId[actual] = id;

            if (actual == 0)
            {
                if (lowerPending)
                {
                    ++highRun;

                    if (highRun > performance.maxHighRun)
                    {
                        performance.maxHighRun = highRun;
                    }
                }
            }
            else if (actual == 1)
            {
                highRun = 0;

                if (performance.firstMediumOrder == 0)
                {
                    performance.firstMediumOrder = order;
                }

                if (lowPending)
                {
                    ++mediumRun;

                    if (mediumRun > performance.maxMediumRun)
                    {
                        performance.maxMediumRun = mediumRun;
                    }
                }
            }
            else
            {
                highRun = 0;
                mediumRun = 0;

                if (performance.firstLowOrder == 0)
                {
                    performance.firstLowOrder = order;
                }
            }

            --remaining[actual];

            if (remaining[1] == 0 && remaining[2] == 0)
            {
                highRun = 0;
            }

            if (remaining[2] == 0)
            {
                mediumRun = 0;
            }
        }

        check(
            remaining[0] == 0 &&
            remaining[1] == 0 &&
            remaining[2] == 0,
            "Incomplete priority assignment sequence"
        );

        check(
            performance.high.count == count / 10 * 5 &&
            performance.medium.count == count / 10 * 3 &&
            performance.low.count == count / 10 * 2,
            "Incorrect priority measurement counts"
        );

        check(
            performance.maxHighRun == 5 &&
            performance.maxMediumRun == 5 &&
            performance.firstMediumOrder == 6 &&
            performance.firstLowOrder == 36,
            "Incorrect hierarchical scheduling ratio"
        );

        return performance;
    }

    void printWaitingStatistics(
        const char* name,
        const WaitingStatistics& statistics)
    {
        std::cout
            << name << " requests: " << statistics.count << "\n"
            << name << " average waiting time: "
            << statistics.averageMs() << " ms\n"
            << name << " maximum waiting time: "
            << statistics.maximumMs << " ms\n";
    }

    // Owns all Load Balancer components.
    struct StressSystem
    {
        ShutdownState state;
        RequestRegistry requests;
        WorkerRegistry workers;
        ConnectionHandoff handoff;

        WorkerRecoveryContext recovery;
        TurReceiver tur;
        TwrReceiver twr;
        DispatcherThread td;
        ResponseThread to;
        WorkerMonitorThread tm;
        ShutdownCoordinator coordinator;

        StressSystem()
            : recovery(workers, requests),
            tur(handoff, requests, state),
            twr(handoff, workers, requests),
            td(requests, workers),
            to(requests),
            tm(workers, WorkerRecoveryContext::handleTimeout, &recovery),
            coordinator(state, requests, workers, handoff, tur, twr, td, to, tm)
        {
            check(state.isValid(), "Invalid shutdown state");
            check(requests.isValid(), "Invalid request registry");
            check(workers.isValid(), "Invalid worker registry");

            checkResult(twr.start(), "TWR startup failed");
            checkResult(to.start(), "TO startup failed");
            checkResult(tm.start(), "TM startup failed");
            checkResult(tur.start("127.0.0.1", 0), "TUR startup failed");
        }

        StressSystem(const StressSystem&) = delete;
        StressSystem& operator=(const StressSystem&) = delete;

        void checkHealth()
        {
            checkResult(tur.getStatistics().lastError, "TUR failure");
            checkResult(twr.getStatistics().lastError, "TWR failure");
            checkResult(td.getStatistics().lastError, "TD failure");
            checkResult(to.getStatistics().lastError, "TO failure");
            checkResult(tm.getStatistics().lastError, "TM failure");
            checkResult(requests.getFatalError(), "Request registry failure");
            checkResult(workers.getFatalError(), "Worker registry failure");
        }
    };

    // Owns one TCP worker and its functional threads.
    class StressWorker
    {
    public:
        StressWorker()
        {
            InitializeCriticalSection(&sendLock_);
        }

        ~StressWorker()
        {
            delete thb_;
            delete tp_;

            client_.disconnect();

            DeleteCriticalSection(&sendLock_);
        }

        StressWorker(const StressWorker&) = delete;
        StressWorker& operator=(const StressWorker&) = delete;

        void start(uint16_t port, uint64_t workerId)
        {
            checkResult(
                client_.connectTo("127.0.0.1", port),
                "Stress worker connection failed"
            );

            RegisterWrPayload registration;
            registration.workerId = workerId;

            sendChecked(client_, registration);

            tp_ = new (std::nothrow) WorkerProcessingThread(
                client_.getSocket(), sendLock_, &sendError_
            );

            thb_ = new (std::nothrow) WorkerHeartbeatThread(
                client_.getSocket(), sendLock_, &sendError_
            );

            check(
                tp_ != nullptr && thb_ != nullptr,
                "Worker thread allocation failed"
            );

            checkResult(tp_->start(), "TP startup failed");
            checkResult(thb_->start(), "THB startup failed");
        }

        WorkerProcessingStatistics stop()
        {
            checkResult(thb_->stop(), "THB shutdown failed");
            checkResult(tp_->stop(), "TP shutdown failed");

            const WorkerProcessingStatistics processing = tp_->getStatistics();
            const WorkerHeartbeatStatistics heartbeat = thb_->getStatistics();

            check(
                !processing.running &&
                !heartbeat.running &&
                processing.lastError == 0 &&
                heartbeat.lastError == 0 &&
                processing.shutdownError == 0 &&
                heartbeat.shutdownError == 0 &&
                processing.receivedAssignments == processing.processedAssignments &&
                processing.processedAssignments == processing.sentResults &&
                sendError_ == 0,
                "Incorrect final worker state"
            );

            return processing;
        }

        void disconnect()
        {
            checkResult(client_.disconnect(), "Worker cleanup failed");
        }

    private:
        TcpClient client_;

        CRITICAL_SECTION sendLock_;
        int sendError_ = 0;

        WorkerProcessingThread* tp_ = nullptr;
        WorkerHeartbeatThread* thb_ = nullptr;
    };

    RequestDrainSnapshot getSnapshot(StressSystem& system)
    {
        RequestDrainSnapshot snapshot;

        checkResult(
            system.requests.getDrainSnapshot(snapshot),
            "Drain snapshot failed"
        );

        check(snapshot.valid, "Invalid drain snapshot");

        return snapshot;
    }

    ReceiveStatus waitForMessage(
        TcpClient& client,
        MessageReceiver& receiver,
        uint64_t started,
        DWORD timeoutMs,
        int& socketError,
        StressSystem* system = nullptr)
    {
        while (true)
        {
            check(
                GetTickCount64() - started < timeoutMs,
                "Stress receive timed out"
            );

            const ReceiveStatus status =
                receiver.receive(client.getSocket(), socketError);

            if (status != ReceiveStatus::WouldBlock)
            {
                return status;
            }

            if (system != nullptr)
            {
                system->checkHealth();
            }

            fd_set readSet;

            FD_ZERO(&readSet);
            FD_SET(client.getSocket(), &readSet);

            timeval timeout = {};
            timeout.tv_usec = 10000;

            const int selected = select(
                0, &readSet, nullptr, nullptr, &timeout
            );

            check(selected != SOCKET_ERROR, "Stress socket select failed");
        }
    }

    void checkEmptySemaphore(HANDLE semaphore)
    {
        check(
            semaphore != nullptr &&
            WaitForSingleObject(semaphore, 0) == WAIT_TIMEOUT,
            "Unexpected remaining semaphore signal"
        );
    }

    // Runs the same TCP scenario at different workload sizes.
    void runStressScenario(std::size_t count)
    {
        check(
            count > 0 &&
            count <= MAX_REQUESTS &&
            count % 10 == 0,
            "Invalid stress workload size"
        );

        const std::size_t expectedHigh = count / 10 * 5;
        const std::size_t expectedMedium = count / 10 * 3;
        const std::size_t expectedLow = count / 10 * 2;

        std::cout
            << "\n       Starting stress workload: "
            << count << " requests\n";

        StressSystem system;
        TcpClient user;
        StressWorker workers[WORKER_COUNT];

        checkResult(
            user.connectTo("127.0.0.1", system.tur.getPort()),
            "Stress user connection failed"
        );

        RegisterUrPayload registration;

        sendChecked(user, registration);

        // STEP 1: Register all workers before dispatch begins.
        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            workers[i].start(system.tur.getPort(), i + 1);

            waitUntil(
                [&]()
                {
                    system.checkHealth();
                    return system.workers.getFreeWorkerCount() == i + 1;
                },
                "Stress worker registration timed out"
            );
        }

        waitUntil(
            [&]()
            {
                system.checkHealth();
                return system.tur.getStatistics().activeUsers == 1;
            },
            "Stress user registration timed out"
        );

        uint64_t totalRequestBytes = 0;

        const uint64_t workloadStarted = GetTickCount64();
        PerformanceTimer timer;

        // STEP 2: Populate the priority queues.
        for (uint64_t id = 1; id <= count; ++id)
        {
            check(
                GetTickCount64() - workloadStarted < WORKLOAD_TIMEOUT_MS,
                "Stress request submission timed out"
            );

            uint8_t data[DATA_SIZE] = {};
            RequestPayload request;

            check(makeRequest(id, data, request), "Stress request generation failed");

            totalRequestBytes += sendChecked(user, request);

            if (id % 1000 == 0)
            {
                system.checkHealth();

                std::cout
                    << "       Requests transmitted: "
                    << id << "/" << count << "\n";
            }
        }

        waitUntil(
            [&]()
            {
                system.checkHealth();
                return system.tur.getStatistics().observedRequests == count;
            },
            "Stress request admission timed out",
            ADMISSION_TIMEOUT_MS
        );

        const RequestDrainSnapshot initial = getSnapshot(system);

        check(
            initial.totalRequests == count &&
            initial.queuedRequests == count &&
            initial.queuedHighRequests == expectedHigh &&
            initial.queuedMediumRequests == expectedMedium &&
            initial.queuedLowRequests == expectedLow &&
            initial.inProgressRequests == 0 &&
            initial.completedRequests == 0 &&
            initial.cancelledRequests == 0 &&
            initial.queuedResponses == 0 &&
            initial.activeResponses == 0 &&
            initial.reservedRequestId == 0,
            "Incorrect initial stress queues"
        );

        std::cout
            << "       Initial QH size: " << initial.queuedHighRequests << "\n"
            << "       Initial QM size: " << initial.queuedMediumRequests << "\n"
            << "       Initial QL size: " << initial.queuedLowRequests << "\n";

        ResponseTracker tracker(count);
        MessageReceiver receiver;

        uint64_t totalResponseBytes = 0;

        // STEP 3: Start dispatching the complete backlog.
        const LONGLONG dispatchStarted = PerformanceTimer::capture();

        checkResult(system.td.start(), "TD startup failed");

        // STEP 4: Receive and validate every response.
        for (std::size_t i = 0; i < count; ++i)
        {
            int socketError = 0;

            const ReceiveStatus status = waitForMessage(
                user, receiver, workloadStarted,
                WORKLOAD_TIMEOUT_MS, socketError, &system
            );

            if (status != ReceiveStatus::MessageReady)
            {
                std::cerr << "       Socket error: " << socketError << "\n";
            }

            check(
                status == ReceiveStatus::MessageReady,
                "Stress response reception failed"
            );

            MessageHeader header = {};
            const uint8_t* payload = nullptr;

            check(
                receiver.getMessage(header, payload) &&
                header.type == MessageType::RESPONSE &&
                header.version == Constants::PROTOCOL_VERSION,
                "Incorrect stress response message"
            );

            ResponsePayload response;

            check(
                PayloadCodec::deserializeResponse(payload, header.length, response),
                "Stress response decoding failed"
            );

            const ValidationStatus validation = tracker.accept(response);

            if (validation != ValidationStatus::Accepted)
            {
                std::cerr
                    << "       Invalid response ID: "
                    << response.clientRequestId << "\n"
                    << "       Duplicate responses: "
                    << tracker.getDuplicateCount() << "\n"
                    << "       Invalid responses: "
                    << tracker.getInvalidCount() << "\n";
            }

            check(
                validation == ValidationStatus::Accepted,
                "Duplicate or invalid stress response"
            );

            totalResponseBytes += Constants::HEADER_SIZE + header.length;

            check(receiver.consumeMessage(), "Stress response consumption failed");

            if ((i + 1) % 1000 == 0)
            {
                std::cout
                    << "       Responses received: "
                    << i + 1 << "/" << count << "\n";
            }
        }

        const LONGLONG workloadFinished = PerformanceTimer::capture();

        const double preparationMs = timer.elapsedBetween(
            timer.getStart(), dispatchStarted
        );

        const double processingMs = timer.elapsedBetween(
            dispatchStarted, workloadFinished
        );

        const double totalMs = timer.elapsedBetween(
            timer.getStart(), workloadFinished
        );

        check(
            preparationMs >= 0.0 &&
            processingMs > 0.0 &&
            totalMs > 0.0,
            "Invalid workload performance measurement"
        );

        const double processingThroughput =
            static_cast<double>(count) * 1000.0 / processingMs;

        const double overallThroughput =
            static_cast<double>(count) * 1000.0 / totalMs;

        check(
            tracker.isComplete() &&
            tracker.getCounts().high == expectedHigh &&
            tracker.getCounts().medium == expectedMedium &&
            tracker.getCounts().low == expectedLow,
            "Incomplete stress response workload"
        );

        // STEP 5: Verify processing and response delivery completion.
        waitUntil(
            [&]()
            {
                system.checkHealth();

                const ResponseThreadStatistics output = system.to.getStatistics();

                if (output.sentResponses != count ||
                    system.workers.getFreeWorkerCount() != WORKER_COUNT)
                {
                    return false;
                }

                return getSnapshot(system).isDrained();
            },
            "Stress workload did not drain"
        );

        uint64_t processedResults = 0;
        uint64_t totalResultBytes = 0;
        uint64_t workerResults[WORKER_COUNT] = {};

        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            const WorkerProcessingStatistics processing = workers[i].stop();

            workerResults[i] = processing.sentResults;
            processedResults += processing.sentResults;
            totalResultBytes += processing.totalBytesSent;
        }

        check(processedResults == count, "Worker processing count mismatch");

        // STEP 6: Perform coordinated graceful shutdown.
        ShutdownReport report;

        checkResult(
            system.coordinator.shutdown(report),
            "Stress system shutdown failed"
        );

        const RequestDrainSnapshot & final = report.finalSnapshot;
        const DispatcherStatistics td = system.td.getStatistics();
        const TwrStatistics twr = system.twr.getStatistics();
        const ResponseThreadStatistics to = system.to.getStatistics();
        const WorkerMonitorStatistics tm = system.tm.getStatistics();
        const TurStatistics tur = system.tur.getStatistics();

        check(
            report.admissionClosed &&
            !report.processingTimedOut &&
            !report.responseTimedOut &&
            report.cancellation.getTotalCancelled() == 0 &&
            final.totalRequests == count &&
            final.completedRequests == count &&
            final.cancelledRequests == 0 &&
            final.sentResponses == count &&
            final.undeliveredResponses == 0 &&
            final.isDrained(),
            "Incorrect final stress request state"
        );

        check(
            td.successfulAssignments == count &&
            twr.registeredWorkers == WORKER_COUNT &&
            twr.observedResults == count &&
            twr.acceptedResults == count &&
            twr.rejectedResults == 0 &&
            twr.releasedWorkers == count &&
            twr.recoveredRequests == 0 &&
            tm.expiredWorkers == 0 &&
            to.sentResponses == count &&
            to.skippedResponses == 0 &&
            to.failedResponses == 0 &&
            tur.observedRequests == count,
            "Incorrect final stress system statistics"
        );

        check(
            totalRequestBytes == count * 22 &&
            td.totalBytesSent == count * 30 &&
            totalResultBytes == count * 34 &&
            totalResponseBytes == count * 27 &&
            to.totalBytesSent == totalResponseBytes,
            "Stress message byte count mismatch"
        );

        check(
            system.state.getSnapshot().phase == ShutdownPhase::STOPPED &&
            !td.running &&
            !to.running &&
            !tm.running &&
            !tur.acceptingConnections &&
            tur.listeningPort == 0 &&
            tur.pendingConnections == 0 &&
            tur.activeUsers == 0 &&
            twr.activeWorkers == 0 &&
            system.handoff.isSealed() &&
            system.handoff.isEmpty() &&
            system.workers.getActiveWorkerCount() == 0 &&
            system.workers.getFreeWorkerCount() == 0 &&
            system.workers.getFreeQueueSize() == 0,
            "Stress shutdown retained active resources"
        );

        checkEmptySemaphore(system.requests.getRequestsSemaphore());
        checkEmptySemaphore(system.requests.getResponsesSemaphore());
        checkEmptySemaphore(system.workers.getFreeWorkersSemaphore());

        // STEP 7: Confirm that no duplicate response remains.
        int socketError = 0;

        const ReceiveStatus finalStatus = waitForMessage(
            user, receiver, GetTickCount64(), TEST_TIMEOUT_MS, socketError
        );

        check(
            finalStatus == ReceiveStatus::ConnectionClosed ||
            (finalStatus == ReceiveStatus::SocketError &&
                socketError == WSAECONNRESET),
            "Unexpected extra response after stress shutdown"
        );

        checkResult(user.disconnect(), "Stress user cleanup failed");

        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            workers[i].disconnect();
        }

        // STEP 8: Analyze recorded waiting times and dispatch order.
        const PriorityPerformance priorityPerformance =
            measurePriorityPerformance(
                system.requests, count, timer,
                dispatchStarted, workloadFinished
            );

        const uint64_t totalProtocolBytes =
            totalRequestBytes +
            td.totalBytesSent +
            totalResultBytes +
            totalResponseBytes;

        // STEP 9: Print verified workload results.
        std::cout
            << "\n================================\n"
            << "        STRESS TEST RESULTS\n"
            << "================================\n"
            << "Workers: " << WORKER_COUNT << "\n"
            << "Submitted requests: " << count << "\n"
            << "HIGH responses: " << tracker.getCounts().high << "\n"
            << "MEDIUM responses: " << tracker.getCounts().medium << "\n"
            << "LOW responses: " << tracker.getCounts().low << "\n"
            << "Processed results: " << processedResults << "\n"
            << "Successful assignments: " << td.successfulAssignments << "\n"
            << "Missing responses: " << tracker.getMissingCount() << "\n"
            << "Duplicate responses: " << tracker.getDuplicateCount() << "\n"
            << "Invalid responses: " << tracker.getInvalidCount() << "\n"
            << "Cancelled requests: " << final.cancelledRequests << "\n"
            << "Recovered requests: " << twr.recoveredRequests << "\n"
            << "Expired workers: " << tm.expiredWorkers << "\n";

        std::cout << "\n[WORKER DISTRIBUTION]\n";

        for (std::size_t i = 0; i < WORKER_COUNT; ++i)
        {
            std::cout
                << "Worker " << i + 1 << ": "
                << workerResults[i] << " results\n";
        }

        std::cout
            << "\n[PROTOCOL TRAFFIC]\n"
            << "Total REQUEST bytes: " << totalRequestBytes << "\n"
            << "Total ASSIGN bytes: " << td.totalBytesSent << "\n"
            << "Total RESULT bytes: " << totalResultBytes << "\n"
            << "Total RESPONSE bytes: " << totalResponseBytes << "\n"
            << "Total workload protocol bytes: " << totalProtocolBytes << "\n";

        const std::ios::fmtflags previousFlags = std::cout.flags();
        const std::streamsize previousPrecision = std::cout.precision();

        std::cout
            << std::fixed << std::setprecision(3)
            << "\n[PERFORMANCE]\n"
            << "Queue preparation duration: " << preparationMs << " ms\n"
            << "Processing and response duration: " << processingMs << " ms\n"
            << "Total workload duration: " << totalMs << " ms\n"
            << "Processing throughput: " << processingThroughput << " requests/s\n"
            << "Overall throughput: " << overallThroughput << " requests/s\n"
            << "\n[PRIORITY WAITING TIMES]\n";

        printWaitingStatistics("HIGH", priorityPerformance.high);
        printWaitingStatistics("MEDIUM", priorityPerformance.medium);
        printWaitingStatistics("LOW", priorityPerformance.low);

        std::cout.flags(previousFlags);
        std::cout.precision(previousPrecision);

        std::cout
            << "\n[PRIORITY SCHEDULING]\n"
            << "Verified first assignments: " << count << "\n"
            << "Maximum HIGH run with lower queues pending: "
            << priorityPerformance.maxHighRun << "\n"
            << "Maximum MEDIUM count between LOW assignments: "
            << priorityPerformance.maxMediumRun << "\n"
            << "First MEDIUM assignment position: "
            << priorityPerformance.firstMediumOrder << "\n"
            << "First LOW assignment position: "
            << priorityPerformance.firstLowOrder << "\n"
            << "HIGH FIFO ordering: VERIFIED\n"
            << "MEDIUM FIFO ordering: VERIFIED\n"
            << "LOW FIFO ordering: VERIFIED\n"
            << "Scheduling violations: 0\n"
            << "Hierarchical priority ratio: 5:1 VERIFIED\n"
            << "[PASS] Priority waiting time and scheduling verification test\n"

            << "\n[SHUTDOWN]\n"
            << "Remaining queued requests: " << final.queuedRequests << "\n"
            << "Remaining active requests: " << final.inProgressRequests << "\n"
            << "Remaining responses: " << final.getPendingResponseCount() << "\n"
            << "Remaining free worker tokens: "
            << system.workers.getFreeQueueSize() << "\n"
            << "Shutdown duration: " << report.elapsedMs << " ms\n"
            << "Shutdown error: " << report.error << "\n"
            << "Final phase: STOPPED\n"
            << "================================\n";

        if (count == SMOKE_REQUESTS)
        {
            std::cout
                << "[PASS] Five-worker stress infrastructure TCP test\n";
        }
        else
        {
            std::cout
                << "[PASS] 10000-request five-worker stress test\n";
        }
    }
}

// Runs stress workload infrastructure and full stress tests.
void runStressInfrastructureTests()
{
    WinsockContext winsock;

    checkResult(winsock.initialize(), "Winsock initialization failed");

    testWorkloadGeneration();
    testResponseValidation();
    testFirstAssignmentTiming();

    runStressScenario(SMOKE_REQUESTS);
    runStressScenario(MAX_REQUESTS);

    checkResult(winsock.cleanup(), "Winsock cleanup failed");

    std::cout << "All stress infrastructure tests passed.\n";
}