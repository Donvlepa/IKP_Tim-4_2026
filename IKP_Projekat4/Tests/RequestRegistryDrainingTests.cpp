#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>

#include "RequestRegistry.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "RequestProcessor.h"
#include "UserResponseReceiver.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

    constexpr uint64_t WORKER_ID = 7;

    constexpr uint8_t REQUEST_DATA[] =
    {
        10, 20, 30, 40, 50
    };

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

    struct TcpPair
    {
        SOCKET listener = INVALID_SOCKET;
        SOCKET client = INVALID_SOCKET;
        SOCKET server = INVALID_SOCKET;

        explicit TcpPair(bool smallBuffers = false)
        {
            checkResult(
                SocketUtils::createTcpSocket(listener),
                "Listener creation failed"
            );

            checkResult(
                SocketUtils::bindSocket(
                    listener, "127.0.0.1", 0),
                "Listener binding failed"
            );

            checkResult(
                SocketUtils::listenSocket(listener),
                "Listener startup failed"
            );

            uint16_t port = 0;

            checkResult(
                SocketUtils::getLocalPort(listener, port),
                "Local port retrieval failed"
            );

            checkResult(
                SocketUtils::createTcpSocket(client),
                "Client creation failed"
            );

            if (smallBuffers)
            {
                const int bufferSize = 1024;

                check(
                    setsockopt(
                        client,
                        SOL_SOCKET,
                        SO_RCVBUF,
                        reinterpret_cast<const char*>(
                            &bufferSize),
                        sizeof(bufferSize)
                    ) == 0,
                    "Client receive buffer setup failed"
                );
            }

            checkResult(
                SocketUtils::connectSocket(
                    client, "127.0.0.1", port),
                "Client connection failed"
            );

            checkResult(
                SocketUtils::acceptSocket(listener, server),
                "Server connection acceptance failed"
            );

            if (smallBuffers)
            {
                const int bufferSize = 1024;

                check(
                    setsockopt(
                        server,
                        SOL_SOCKET,
                        SO_SNDBUF,
                        reinterpret_cast<const char*>(
                            &bufferSize),
                        sizeof(bufferSize)
                    ) == 0,
                    "Server send buffer setup failed"
                );
            }

            checkResult(
                SocketUtils::setNonBlocking(client, true),
                "Client non-blocking setup failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(server, true),
                "Server non-blocking setup failed"
            );

            checkResult(
                SocketUtils::closeSocket(listener),
                "Listener cleanup failed"
            );
        }

        ~TcpPair()
        {
            SocketUtils::closeSocket(server);
            SocketUtils::closeSocket(client);
            SocketUtils::closeSocket(listener);
        }

        TcpPair(const TcpPair&) = delete;
        TcpPair& operator=(const TcpPair&) = delete;
    };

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

    uint64_t submitRequest(
        RequestRegistry& registry,
        SOCKET socketHandle,
        uint64_t sessionId,
        uint64_t clientRequestId,
        Priority priority)
    {
        RequestPayload request;

        request.clientRequestId = clientRequestId;
        request.priority = priority;
        request.data = REQUEST_DATA;

        request.dataSize =
            static_cast<uint32_t>(sizeof(REQUEST_DATA));

        uint64_t lbRequestId = 0;

        checkResult(
            registry.submit(
                socketHandle,
                sessionId,
                request,
                lbRequestId),
            "Request submission failed"
        );

        check(lbRequestId != 0, "Invalid LB request ID");

        return lbRequestId;
    }

    RequestAssignment startAssignment(
        RequestRegistry& registry,
        uint64_t expectedRequestId)
    {
        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Request reservation failed"
        );

        check(
            reservation.lbRequestId == expectedRequestId,
            "Incorrect reserved request"
        );

        RequestAssignment assignment;

        checkResult(
            registry.startAssignment(
                reservation.lbRequestId,
                WORKER_ID,
                assignment),
            "Request assignment failed"
        );

        return assignment;
    }

    void completeRequest(
        RequestRegistry& registry,
        const RequestAssignment& assignment)
    {
        AssignPayload processing;

        processing.lbRequestId = assignment.lbRequestId;
        processing.attemptId = assignment.attemptId;
        processing.priority = assignment.priority;
        processing.data = REQUEST_DATA;

        processing.dataSize =
            static_cast<uint32_t>(sizeof(REQUEST_DATA));

        uint8_t resultData[
            RequestProcessor::RESULT_SIZE
        ] = {};

            ResultPayload result;

            check(
                RequestProcessor::processAssignment(
                    processing,
                    resultData,
                    sizeof(resultData),
                    result),
                "Request processing failed"
            );

            checkResult(
                registry.completeAssignment(
                    WORKER_ID,
                    result),
                "Request completion failed"
            );
    }

    RegisteredRequestInfo getRequest(
        RequestRegistry& registry,
        uint64_t id)
    {
        RegisteredRequestInfo information;

        check(
            registry.getRequest(id, information),
            "Request metadata unavailable"
        );

        return information;
    }

    void checkSignals(
        HANDLE semaphore,
        std::size_t expected)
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
            WaitForSingleObject(semaphore, 0) ==
            WAIT_TIMEOUT,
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

    void testEmptyAndInvalidRegistry()
    {
        RequestRegistry registry;

        const RequestDrainSnapshot empty =
            getSnapshot(registry);

        check(
            empty.totalRequests == 0 &&
            empty.queuedRequests == 0 &&
            empty.inProgressRequests == 0 &&
            empty.completedRequests == 0 &&
            empty.cancelledRequests == 0 &&
            empty.queuedResponses == 0 &&
            empty.activeResponses == 0 &&
            empty.sentResponses == 0 &&
            empty.undeliveredResponses == 0 &&
            empty.reservedRequestId == 0 &&
            empty.activeResponseId == 0 &&
            empty.isProcessingComplete() &&
            empty.isDrained(),
            "Incorrect empty drain snapshot"
        );

        RequestRegistry invalidRegistry(0);

        RequestDrainSnapshot invalid = empty;

        check(
            invalidRegistry.getDrainSnapshot(invalid) != 0 &&
            !invalid.valid &&
            !invalid.isDrained(),
            "Invalid registry reported successful draining"
        );

        std::cout
            << "[PASS] Empty and invalid drain snapshot test\n";
    }

    void testRequestDrainLifecycle()
    {
        TcpPair connection;

        RequestRegistry registry;

        const uint64_t highId =
            submitRequest(
                registry,
                connection.server,
                1,
                101,
                Priority::HIGH
            );

        const uint64_t mediumId =
            submitRequest(
                registry,
                static_cast<SOCKET>(500),
                2,
                102,
                Priority::MEDIUM
            );

        const uint64_t lowId =
            submitRequest(
                registry,
                static_cast<SOCKET>(501),
                3,
                103,
                Priority::LOW
            );

        RequestDrainSnapshot snapshot =
            getSnapshot(registry);

        check(
            snapshot.totalRequests == 3 &&
            snapshot.queuedRequests == 3 &&
            snapshot.queuedHighRequests == 1 &&
            snapshot.queuedMediumRequests == 1 &&
            snapshot.queuedLowRequests == 1 &&
            snapshot.getUnfinishedRequestCount() == 3 &&
            !snapshot.isProcessingComplete() &&
            !snapshot.isDrained(),
            "Incorrect queued request snapshot"
        );

        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            registry.reserveNext(scheduler, reservation),
            "Initial reservation failed"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.reservedRequestId == highId &&
            snapshot.queuedRequests == 3 &&
            snapshot.getUnfinishedRequestCount() == 3 &&
            !snapshot.isDrained(),
            "Reserved request was incorrectly counted"
        );

        checkResult(
            registry.cancelReservation(highId),
            "Reservation cancellation failed"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.reservedRequestId == 0 &&
            snapshot.queuedRequests == 3,
            "Cancelled reservation changed request counts"
        );

        checkSignals(registry.getRequestsSemaphore(), 3);

        const RequestAssignment first =
            startAssignment(registry, highId);

        snapshot = getSnapshot(registry);

        check(
            snapshot.queuedRequests == 2 &&
            snapshot.inProgressRequests == 1 &&
            snapshot.queuedHighRequests == 0 &&
            snapshot.reservedRequestId == 0 &&
            snapshot.getUnfinishedRequestCount() == 3 &&
            !snapshot.isDrained(),
            "Incorrect active assignment snapshot"
        );

        checkResult(
            registry.requeueAssignment(
                highId,
                WORKER_ID,
                first.attemptId),
            "Request requeue failed"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.queuedRequests == 3 &&
            snapshot.inProgressRequests == 0 &&
            snapshot.queuedHighRequests == 1 &&
            snapshot.getUnfinishedRequestCount() == 3,
            "Requeue corrupted drain counts"
        );

        const RequestAssignment second =
            startAssignment(registry, highId);

        check(
            second.attemptId == 2,
            "Incorrect recovered attempt identifier"
        );

        completeRequest(registry, second);

        // Disconnected users must not prevent request processing.
        check(
            registry.markUserDisconnected(2) == 1 &&
            registry.markUserDisconnected(3) == 1,
            "User session invalidation failed"
        );

        const RequestAssignment medium =
            startAssignment(registry, mediumId);

        completeRequest(registry, medium);

        const RequestAssignment low =
            startAssignment(registry, lowId);

        completeRequest(registry, low);

        snapshot = getSnapshot(registry);

        check(
            snapshot.totalRequests == 3 &&
            snapshot.completedRequests == 3 &&
            snapshot.getUnfinishedRequestCount() == 0 &&
            snapshot.queuedResponses == 3 &&
            snapshot.activeResponses == 0 &&
            snapshot.getPendingResponseCount() == 3 &&
            snapshot.isProcessingComplete() &&
            !snapshot.isDrained(),
            "Completed processing incorrectly reported draining"
        );

        checkSignals(registry.getRequestsSemaphore(), 0);
        checkSignals(registry.getResponsesSemaphore(), 3);

        const ResponseDeliveryResult sent =
            registry.deliverNextResponse();

        check(
            sent.status == ResponseDeliveryStatus::Sent &&
            sent.lbRequestId == highId &&
            sent.bytesSent == 27,
            "Successful response delivery failed"
        );

        UserResponseReceiver receiver(connection.client);

        ReceivedUserResponse response;

        checkResult(
            receiver.receive(
                101,
                response,
                TEST_TIMEOUT_MS),
            "Successful response reception failed"
        );

        check(
            response.status == ResponseStatus::SUCCESS &&
            response.summary.sampleCount == 5 &&
            response.summary.sum == 150 &&
            response.summary.minimum == 10 &&
            response.summary.maximum == 50,
            "Incorrect successful response data"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.sentResponses == 1 &&
            snapshot.queuedResponses == 2 &&
            snapshot.activeResponses == 0 &&
            snapshot.undeliveredResponses == 0 &&
            !snapshot.isDrained(),
            "Successful response changed pending counts incorrectly"
        );

        const ResponseDeliveryResult skippedMedium =
            registry.deliverNextResponse();

        check(
            skippedMedium.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&
            skippedMedium.lbRequestId == mediumId,
            "Disconnected medium response was not skipped"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.sentResponses == 1 &&
            snapshot.undeliveredResponses == 1 &&
            snapshot.queuedResponses == 1 &&
            !snapshot.isDrained(),
            "Skipped response was not counted"
        );

        const ResponseDeliveryResult skippedLow =
            registry.deliverNextResponse();

        check(
            skippedLow.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&
            skippedLow.lbRequestId == lowId,
            "Disconnected low response was not skipped"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.valid &&
            snapshot.totalRequests == 3 &&
            snapshot.completedRequests == 3 &&
            snapshot.sentResponses == 1 &&
            snapshot.undeliveredResponses == 2 &&
            snapshot.getUnfinishedRequestCount() == 0 &&
            snapshot.getPendingResponseCount() == 0 &&
            snapshot.isDrained(),
            "Final drain state was not reached"
        );

        check(
            getRequest(registry, highId).responseSent &&
            !getRequest(registry, mediumId).responseSent &&
            !getRequest(registry, lowId).responseSent,
            "Skipped responses were incorrectly marked as sent"
        );

        checkSignals(registry.getResponsesSemaphore(), 0);

        checkResult(
            registry.getFatalError(),
            "Request draining caused a registry failure"
        );

        std::cout
            << "       Total requests: "
            << snapshot.totalRequests << "\n"
            << "       Completed requests: "
            << snapshot.completedRequests << "\n"
            << "       Sent responses: "
            << snapshot.sentResponses << "\n"
            << "       Undelivered responses: "
            << snapshot.undeliveredResponses << "\n"
            << "       Pending responses: "
            << snapshot.getPendingResponseCount() << "\n"
            << "       Drained: YES\n";

        std::cout
            << "[PASS] Request draining lifecycle test\n";
    }

    void testTransportFailureDrain()
    {
        TcpPair connection;

        RequestRegistry registry;

        const uint64_t firstId =
            submitRequest(
                registry,
                connection.server,
                1,
                201,
                Priority::HIGH
            );

        const RequestAssignment first =
            startAssignment(registry, firstId);

        completeRequest(registry, first);

        const uint64_t secondId =
            submitRequest(
                registry,
                connection.server,
                1,
                202,
                Priority::HIGH
            );

        const RequestAssignment second =
            startAssignment(registry, secondId);

        completeRequest(registry, second);

        check(
            shutdown(connection.server, SD_SEND) == 0,
            "Send failure injection failed"
        );

        const ResponseDeliveryResult failed =
            registry.deliverNextResponse();

        check(
            failed.status ==
            ResponseDeliveryStatus::TransportFailed &&
            failed.error != 0 &&
            failed.bytesSent == 0 &&
            failed.lbRequestId == firstId,
            "Transport failure was not preserved"
        );

        RequestDrainSnapshot snapshot =
            getSnapshot(registry);

        check(
            snapshot.completedRequests == 2 &&
            snapshot.sentResponses == 0 &&
            snapshot.undeliveredResponses == 1 &&
            snapshot.queuedResponses == 1 &&
            snapshot.activeResponses == 0 &&
            !snapshot.isDrained(),
            "Failed response was not finalized"
        );

        const ResponseDeliveryResult skipped =
            registry.deliverNextResponse();

        check(
            skipped.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&
            skipped.lbRequestId == secondId,
            "Failed user session was reused"
        );

        snapshot = getSnapshot(registry);

        check(
            snapshot.completedRequests == 2 &&
            snapshot.undeliveredResponses == 2 &&
            snapshot.sentResponses == 0 &&
            snapshot.getPendingResponseCount() == 0 &&
            snapshot.isDrained(),
            "Transport failure prevented final draining"
        );

        check(
            !getRequest(registry, firstId).responseSent &&
            !getRequest(registry, secondId).responseSent,
            "Failed response was marked as sent"
        );

        checkSignals(registry.getResponsesSemaphore(), 0);

        checkResult(
            registry.getFatalError(),
            "Transport failure corrupted registry health"
        );

        std::cout
            << "[PASS] Transport failure drain completion test\n";
    }

    // Saturates a non-blocking TCP connection without
    // reading any data from its receiving endpoint.
    void saturateSendBuffer(SOCKET socketHandle)
    {
        char buffer[4096] = {};

        const uint64_t started = GetTickCount64();

        uint64_t blockedSince = 0;

        bool blocked = false;

        while (true)
        {
            const int sent =
                send(
                    socketHandle,
                    buffer,
                    sizeof(buffer),
                    0
                );

            if (sent > 0)
            {
                blocked = false;
            }
            else
            {
                check(
                    sent == SOCKET_ERROR &&
                    WSAGetLastError() == WSAEWOULDBLOCK,
                    "Send buffer saturation failed"
                );

                const uint64_t now = GetTickCount64();

                if (!blocked)
                {
                    blockedSince = now;

                    blocked = true;
                }

                if (now - blockedSince >= 200)
                {
                    return;
                }

                Sleep(1);
            }

            check(
                GetTickCount64() - started <
                TEST_TIMEOUT_MS,
                "Send buffer saturation timed out"
            );
        }
    }

    struct DeliveryContext
    {
        RequestRegistry* registry = nullptr;

        ResponseDeliveryResult delivery;
    };

    unsigned __stdcall deliveryThread(void* parameter)
    {
        DeliveryContext* context =
            static_cast<DeliveryContext*>(parameter);

        context->delivery =
            context->registry->deliverNextResponse(
                0, 4000
            );

        return 0;
    }

    void testActiveResponseDrainProtection()
    {
        TcpPair connection(true);

        RequestRegistry registry;

        const uint64_t requestId =
            submitRequest(
                registry,
                connection.server,
                1,
                301,
                Priority::HIGH
            );

        const RequestAssignment assignment =
            startAssignment(registry, requestId);

        uint8_t resultData[
            Constants::MAX_RESULT_DATA_SIZE
        ] = {};

            ResultPayload result;

            result.lbRequestId = requestId;
            result.attemptId = assignment.attemptId;
            result.result = resultData;

            result.resultSize =
                static_cast<uint32_t>(sizeof(resultData));

            checkResult(
                registry.completeAssignment(
                    WORKER_ID,
                    result),
                "Large response completion failed"
            );

            saturateSendBuffer(connection.server);

            DeliveryContext context;

            context.registry = &registry;

            HANDLE thread = reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    deliveryThread,
                    &context,
                    0,
                    nullptr
                )
                );

            check(
                thread != nullptr,
                "Active delivery thread creation failed"
            );

            const uint64_t started = GetTickCount64();

            RequestDrainSnapshot active;

            while (true)
            {
                active = getSnapshot(registry);

                if (active.activeResponses == 1)
                {
                    break;
                }

                check(
                    WaitForSingleObject(thread, 0) ==
                    WAIT_TIMEOUT,
                    "Delivery finished before active state observation"
                );

                check(
                    GetTickCount64() - started <
                    TEST_TIMEOUT_MS,
                    "Active response observation timed out"
                );

                Sleep(1);
            }

            check(
                active.completedRequests == 1 &&
                active.queuedResponses == 0 &&
                active.activeResponses == 1 &&
                active.activeResponseId == requestId &&
                active.sentResponses == 0 &&
                active.undeliveredResponses == 0 &&
                active.getPendingResponseCount() == 1 &&
                active.isProcessingComplete() &&
                !active.isDrained(),
                "Active response permitted premature shutdown"
            );

            check(
                WaitForSingleObject(
                    thread,
                    TEST_TIMEOUT_MS + 2000
                ) == WAIT_OBJECT_0,
                "Active delivery did not terminate"
            );

            check(
                CloseHandle(thread) != FALSE,
                "Delivery thread cleanup failed"
            );

            const ResponseDeliveryResult delivery =
                context.delivery;

            const bool wasSent =
                delivery.status == ResponseDeliveryStatus::Sent;

            check(
                wasSent ||
                delivery.status ==
                ResponseDeliveryStatus::TransportFailed,
                "Unexpected active response delivery outcome"
            );

            const RequestDrainSnapshot final =
                getSnapshot(registry);

            check(
                final.totalRequests == 1 &&
                final.completedRequests == 1 &&
                final.queuedResponses == 0 &&
                final.activeResponses == 0 &&
                final.activeResponseId == 0 &&
                final.sentResponses == (wasSent ? 1U : 0U) &&
                final.undeliveredResponses == (wasSent ? 0U : 1U) &&
                final.isDrained(),
                "Active response was not finalized"
            );

            checkSignals(registry.getResponsesSemaphore(), 0);

            checkResult(
                registry.getFatalError(),
                "Active response draining corrupted registry health"
            );

            std::cout
                << "       Queued responses during send: 0\n"
                << "       Active responses during send: 1\n"
                << "       Drained during send: NO\n"
                << "       Drained after delivery: YES\n";

            std::cout
                << "[PASS] Active response premature shutdown protection test\n";
    }
}

// Runs request draining and response tracking tests.
void runRequestRegistryDrainingTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testEmptyAndInvalidRegistry();

    testRequestDrainLifecycle();

    testTransportFailureDrain();

    testActiveResponseDrainProtection();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All request registry draining tests passed.\n";
}