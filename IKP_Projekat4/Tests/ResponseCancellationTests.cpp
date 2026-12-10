#include <winsock2.h>
#include <Windows.h>
#include <iostream>
#include <cstdlib>

#include "RequestRegistry.h"
#include "RequestProcessor.h"
#include "ResponseThread.h"
#include "UserResponseReceiver.h"
#include "ShutdownState.h"
#include "TurReceiver.h"
#include "ConnectionHandoff.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;
    constexpr uint64_t WORKER_ID = 7;

    constexpr uint8_t REQUEST_DATA[] = { 10, 20, 30, 40, 50 };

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

    template<typename Predicate>
    void waitUntil(Predicate predicate, const char* message)
    {
        const uint64_t started = GetTickCount64();

        while (!predicate())
        {
            check(
                GetTickCount64() - started < TEST_TIMEOUT_MS,
                message
            );

            Sleep(1);
        }
    }

    struct TcpPair
    {
        SOCKET listener = INVALID_SOCKET;
        SOCKET client = INVALID_SOCKET;
        SOCKET server = INVALID_SOCKET;

        TcpPair()
        {
            checkResult(
                SocketUtils::createTcpSocket(listener),
                "Listener creation failed"
            );

            checkResult(
                SocketUtils::bindSocket(listener, "127.0.0.1", 0),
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

            checkResult(
                SocketUtils::connectSocket(client, "127.0.0.1", port),
                "Client connection failed"
            );

            checkResult(
                SocketUtils::acceptSocket(listener, server),
                "Connection acceptance failed"
            );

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

    RequestDrainSnapshot getSnapshot(RequestRegistry& registry)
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

    RequestPayload makeRequest(
        uint64_t clientRequestId,
        Priority priority)
    {
        RequestPayload request;

        request.clientRequestId = clientRequestId;
        request.priority = priority;
        request.data = REQUEST_DATA;
        request.dataSize = static_cast<uint32_t>(sizeof(REQUEST_DATA));

        return request;
    }

    uint64_t submitRequest(
        RequestRegistry& registry,
        SOCKET socketHandle,
        uint64_t sessionId,
        uint64_t clientRequestId)
    {
        const RequestPayload request =
            makeRequest(clientRequestId, Priority::HIGH);

        uint64_t requestId = 0;

        checkResult(
            registry.submit(
                socketHandle, sessionId, request, requestId),
            "Request submission failed"
        );

        check(requestId != 0, "Invalid request ID");

        return requestId;
    }

    template<typename Payload>
    void sendChecked(TcpClient& client, const Payload& payload)
    {
        std::size_t bytesSent = 0;

        checkResult(
            MessageIO::sendMessage(
                client.getSocket(), payload, bytesSent),
            "Message transmission failed"
        );

        check(bytesSent > 0, "Empty message transmission");
    }

    RequestAssignment assignRequest(
        RequestRegistry& registry,
        uint64_t expectedId)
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
                expectedId, WORKER_ID, assignment),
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

        uint8_t resultData[RequestProcessor::RESULT_SIZE] = {};

        ResultPayload result;

        check(
            RequestProcessor::processAssignment(
                processing, resultData, sizeof(resultData), result),
            "Request processing failed"
        );

        checkResult(
            registry.completeAssignment(WORKER_ID, result),
            "Request completion failed"
        );
    }

    void checkCancelledResponse(
        UserResponseReceiver& receiver,
        uint64_t clientRequestId)
    {
        ReceivedUserResponse response;

        checkResult(
            receiver.receive(
                clientRequestId, response, TEST_TIMEOUT_MS),
            "Cancellation response reception failed"
        );

        check(
            response.clientRequestId == clientRequestId &&
            response.status == ResponseStatus::CANCELLED &&
            response.resultSize == 0 &&
            response.bytesReceived == 17 &&
            response.summary.sampleCount == 0 &&
            response.summary.sum == 0 &&
            response.summary.minimum == 0 &&
            response.summary.maximum == 0,
            "Incorrect cancellation response"
        );
    }

    void checkNoPendingResponses(RequestRegistry& registry)
    {
        const RequestDrainSnapshot snapshot = getSnapshot(registry);

        check(
            snapshot.isDrained() &&
            snapshot.getPendingResponseCount() == 0 &&
            snapshot.activeResponseId == 0 &&
            registry.getResponseQueueSize() == 0,
            "Outstanding responses remain"
        );

        check(
            WaitForSingleObject(
                registry.getResponsesSemaphore(), 0) == WAIT_TIMEOUT,
            "Unexpected response semaphore signal"
        );

        checkResult(
            registry.getFatalError(),
            "Registry internal failure"
        );
    }

    void testMixedResponseDeliveryDuringDrain()
    {
        ShutdownState shutdownState;
        RequestRegistry registry;
        ConnectionHandoff handoff;
        TurReceiver tur(handoff, registry, shutdownState);
        ResponseThread output(registry);

        check(shutdownState.isValid(), "Invalid shutdown state");
        check(registry.isValid(), "Invalid request registry");

        checkResult(
            tur.start("127.0.0.1", 0),
            "TUR startup failed"
        );

        TcpClient user;

        checkResult(
            user.connectTo("127.0.0.1", tur.getPort()),
            "User connection failed"
        );

        RegisterUrPayload registration;
        sendChecked(user, registration);

        sendChecked(user, makeRequest(101, Priority::HIGH));
        sendChecked(user, makeRequest(102, Priority::MEDIUM));
        sendChecked(user, makeRequest(103, Priority::LOW));

        waitUntil(
            [&]()
            {
                const TurStatistics statistics = tur.getStatistics();

                checkResult(statistics.lastError, "TUR internal failure");

                return statistics.activeUsers == 1 &&
                    statistics.observedRequests == 3;
            },
            "Initial request admission timed out"
        );

        const RequestAssignment completed =
            assignRequest(registry, 1);

        completeRequest(registry, completed);

        const RequestAssignment unfinished =
            assignRequest(registry, 2);

        check(
            unfinished.lbRequestId == 2 &&
            getSnapshot(registry).queuedRequests == 1 &&
            getSnapshot(registry).inProgressRequests == 1 &&
            getSnapshot(registry).completedRequests == 1,
            "Incorrect initial request state"
        );

        checkResult(
            shutdownState.requestDrain(),
            "Drain request failed"
        );

        waitUntil(
            [&]()
            {
                const TurStatistics statistics = tur.getStatistics();

                checkResult(statistics.lastError, "TUR drain failure");

                return statistics.draining &&
                    !statistics.acceptingConnections &&
                    statistics.activeUsers == 1;
            },
            "TUR drain acknowledgment timed out"
        );

        // Keep TO active throughout cancellation.
        checkResult(
            output.start(),
            "Output thread startup failed"
        );

        UserResponseReceiver receiver(user.getSocket());

        ReceivedUserResponse success;

        checkResult(
            receiver.receive(101, success, TEST_TIMEOUT_MS),
            "Successful response reception failed"
        );

        check(
            success.status == ResponseStatus::SUCCESS &&
            success.resultSize == 10 &&
            success.bytesReceived == 27 &&
            success.summary.sampleCount == 5 &&
            success.summary.sum == 150 &&
            success.summary.minimum == 10 &&
            success.summary.maximum == 50,
            "Incorrect successful response"
        );

        checkResult(
            shutdownState.beginCancellation(),
            "Cancellation transition failed"
        );

        // No dispatcher, monitor or worker receiver is running.
        RequestCancellationResult cancellation;

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Unfinished request cancellation failed"
        );

        check(
            cancellation.cancelledQueued == 1 &&
            cancellation.cancelledInProgress == 1 &&
            cancellation.getTotalCancelled() == 2,
            "Incorrect cancellation counts"
        );

        // Queued cancellations are published before active ones.
        checkCancelledResponse(receiver, 103);
        checkCancelledResponse(receiver, 102);

        waitUntil(
            [&]()
            {
                const ResponseThreadStatistics statistics =
                    output.getStatistics();

                checkResult(
                    statistics.lastError,
                    "Output thread internal failure"
                );

                return statistics.sentResponses == 3;
            },
            "Output response statistics timed out"
        );

        const ResponseThreadStatistics statistics =
            output.getStatistics();

        check(
            statistics.running &&
            statistics.sentResponses == 3 &&
            statistics.skippedResponses == 0 &&
            statistics.failedResponses == 0 &&
            statistics.totalBytesSent == 61 &&
            statistics.lastTransportError == 0 &&
            statistics.lastResult.status ==
            ResponseDeliveryStatus::Sent &&
            statistics.lastResult.responseStatus ==
            ResponseStatus::CANCELLED &&
            statistics.lastResult.clientRequestId == 102 &&
            statistics.lastResult.bytesSent == 17,
            "Incorrect output thread statistics"
        );

        const RequestDrainSnapshot snapshot = getSnapshot(registry);

        check(
            snapshot.totalRequests == 3 &&
            snapshot.completedRequests == 1 &&
            snapshot.cancelledRequests == 2 &&
            snapshot.sentResponses == 3 &&
            snapshot.undeliveredResponses == 0 &&
            snapshot.isDrained(),
            "Mixed response delivery did not finish draining"
        );

        const RegisteredRequestInfo first = getRequest(registry, 1);
        const RegisteredRequestInfo second = getRequest(registry, 2);
        const RegisteredRequestInfo third = getRequest(registry, 3);

        check(
            first.status == RequestStatus::COMPLETED &&
            first.responseSent &&
            second.status == RequestStatus::CANCELLED &&
            second.responseSent &&
            third.status == RequestStatus::CANCELLED &&
            third.responseSent &&
            first.userConnected &&
            second.userConnected &&
            third.userConnected,
            "Incorrect final request metadata"
        );

        checkNoPendingResponses(registry);

        // Repeated cancellation must not create new responses.
        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Repeated cancellation failed"
        );

        check(
            cancellation.getTotalCancelled() == 0,
            "Repeated cancellation created additional responses"
        );

        ReceivedUserResponse unexpected;

        check(
            receiver.receive(999, unexpected, 100) == WSAETIMEDOUT,
            "Unexpected duplicate response"
        );

        checkResult(
            shutdownState.beginStopping(),
            "Stopping transition failed"
        );

        checkResult(output.stop(), "Output thread shutdown failed");

        checkResult(user.disconnect(), "User disconnection failed");

        checkResult(tur.stop(), "TUR shutdown failed");

        checkResult(
            shutdownState.markStopped(),
            "Shutdown completion failed"
        );

        check(
            !output.getStatistics().running &&
            tur.getStatistics().activeUsers == 0 &&
            shutdownState.getSnapshot().phase == ShutdownPhase::STOPPED,
            "Shutdown did not complete"
        );

        std::cout
            << "       SUCCESS responses: 1\n"
            << "       CANCELLED responses: 2\n"
            << "       Total RESPONSE bytes: "
            << statistics.totalBytesSent << "\n"
            << "       Result sum: " << success.summary.sum << "\n"
            << "       Duplicate responses: 0\n"
            << "       Drained: YES\n"
            << "[PASS] Mixed SUCCESS and CANCELLED TCP delivery test\n";
    }

    void testDisconnectedCancellationResponse()
    {
        RequestRegistry registry;

        const uint64_t requestId = submitRequest(
            registry, static_cast<SOCKET>(1000), 1, 201
        );

        check(
            registry.markUserDisconnected(1) == 1,
            "User session invalidation failed"
        );

        RequestCancellationResult cancellation;

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Disconnected request cancellation failed"
        );

        check(
            cancellation.getTotalCancelled() == 1,
            "Incorrect disconnected cancellation count"
        );

        const ResponseDeliveryResult delivery =
            registry.deliverNextResponse();

        check(
            delivery.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&
            delivery.responseStatus == ResponseStatus::CANCELLED &&
            delivery.lbRequestId == requestId &&
            delivery.clientRequestId == 201 &&
            delivery.bytesSent == 0 &&
            delivery.error == 0,
            "Disconnected cancellation response was not skipped"
        );

        const RegisteredRequestInfo information =
            getRequest(registry, requestId);

        check(
            information.status == RequestStatus::CANCELLED &&
            !information.userConnected &&
            !information.responseSent,
            "Skipped cancellation metadata was corrupted"
        );

        const RequestDrainSnapshot snapshot = getSnapshot(registry);

        check(
            snapshot.cancelledRequests == 1 &&
            snapshot.sentResponses == 0 &&
            snapshot.undeliveredResponses == 1 &&
            snapshot.isDrained(),
            "Disconnected cancellation prevented draining"
        );

        checkNoPendingResponses(registry);

        check(
            registry.deliverNextResponse().status ==
            ResponseDeliveryStatus::Idle,
            "Skipped cancellation response was repeated"
        );

        std::cout
            << "[PASS] Disconnected CANCELLED response finalization test\n";
    }

    void testCancellationTransportFailure()
    {
        TcpPair failedConnection;
        TcpPair validConnection;

        RequestRegistry registry;

        const uint64_t firstId = submitRequest(
            registry, failedConnection.server, 1, 301
        );

        const uint64_t secondId = submitRequest(
            registry, failedConnection.server, 1, 302
        );

        const uint64_t thirdId = submitRequest(
            registry, validConnection.server, 2, 303
        );

        RequestCancellationResult cancellation;

        checkResult(
            registry.cancelUnfinishedRequests(cancellation),
            "Request cancellation failed"
        );

        check(
            cancellation.cancelledQueued == 3,
            "Incorrect queued cancellation count"
        );

        check(
            shutdown(failedConnection.server, SD_SEND) == 0,
            "Transport failure injection failed"
        );

        const ResponseDeliveryResult failed =
            registry.deliverNextResponse();

        check(
            failed.status == ResponseDeliveryStatus::TransportFailed &&
            failed.responseStatus == ResponseStatus::CANCELLED &&
            failed.lbRequestId == firstId &&
            failed.error != 0 &&
            failed.bytesSent == 0,
            "Cancellation transport failure was not handled"
        );

        const ResponseDeliveryResult skipped =
            registry.deliverNextResponse();

        check(
            skipped.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&
            skipped.responseStatus == ResponseStatus::CANCELLED &&
            skipped.lbRequestId == secondId &&
            skipped.bytesSent == 0,
            "Failed user session was reused"
        );

        const ResponseDeliveryResult sent =
            registry.deliverNextResponse();

        check(
            sent.status == ResponseDeliveryStatus::Sent &&
            sent.responseStatus == ResponseStatus::CANCELLED &&
            sent.lbRequestId == thirdId &&
            sent.bytesSent == 17 &&
            sent.error == 0,
            "Unrelated cancellation delivery failed"
        );

        UserResponseReceiver receiver(validConnection.client);

        checkCancelledResponse(receiver, 303);

        const RegisteredRequestInfo first = getRequest(registry, firstId);
        const RegisteredRequestInfo second = getRequest(registry, secondId);
        const RegisteredRequestInfo third = getRequest(registry, thirdId);

        check(
            first.status == RequestStatus::CANCELLED &&
            !first.userConnected &&
            !first.responseSent &&
            second.status == RequestStatus::CANCELLED &&
            !second.userConnected &&
            !second.responseSent &&
            third.status == RequestStatus::CANCELLED &&
            third.userConnected &&
            third.responseSent,
            "Transport failure corrupted request metadata"
        );

        const RequestDrainSnapshot snapshot = getSnapshot(registry);

        check(
            snapshot.totalRequests == 3 &&
            snapshot.cancelledRequests == 3 &&
            snapshot.sentResponses == 1 &&
            snapshot.undeliveredResponses == 2 &&
            snapshot.isDrained(),
            "Transport failure prevented final draining"
        );

        checkNoPendingResponses(registry);

        check(
            registry.deliverNextResponse().status ==
            ResponseDeliveryStatus::Idle,
            "Failed cancellation response was retried"
        );

        std::cout
            << "       Failed responses: 1\n"
            << "       Skipped responses: 1\n"
            << "       Sent cancellation responses: 1\n"
            << "       Pending responses: 0\n"
            << "[PASS] CANCELLED response transport failure isolation test\n";
    }
}

// Runs cancellation response delivery tests.
void runResponseCancellationTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testMixedResponseDeliveryDuringDrain();
    testDisconnectedCancellationResponse();
    testCancellationTransportFailure();

    checkResult(winsock.cleanup(), "Winsock cleanup failed");

    std::cout << "All response cancellation tests passed.\n";
}