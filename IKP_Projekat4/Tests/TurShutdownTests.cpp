#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>

#include "ShutdownState.h"
#include "TurReceiver.h"
#include "ConnectionHandoff.h"
#include "RequestRegistry.h"
#include "RequestProcessor.h"
#include "UserResponseReceiver.h"
#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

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

    template<typename Predicate>
    void waitUntil(
        TurReceiver& tur,
        Predicate predicate,
        const char* message)
    {
        const uint64_t started = GetTickCount64();

        while (true)
        {
            checkResult(
                tur.getStatistics().lastError,
                "TUR internal error"
            );

            if (predicate())
            {
                return;
            }

            check(
                GetTickCount64() - started < TEST_TIMEOUT_MS,
                message
            );

            Sleep(1);
        }
    }

    template<typename Payload>
    std::size_t sendChecked(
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
            "Message transmission failed"
        );

        check(bytesSent > 0, "Empty message transmission");

        return bytesSent;
    }

    struct DrainContext
    {
        ShutdownState* shutdown = nullptr;
        HANDLE readyEvent = nullptr;
        int error = 0;
    };

    unsigned __stdcall requestDrainThread(void* parameter)
    {
        DrainContext* context =
            static_cast<DrainContext*>(parameter);

        if (!SetEvent(context->readyEvent))
        {
            context->error =
                static_cast<int>(GetLastError());

            return 1;
        }

        context->error =
            context->shutdown->requestDrain();

        return context->error == 0 ? 0 : 1;
    }

    void testAdmissionSynchronization()
    {
        ShutdownState shutdown;

        check(shutdown.isValid(), "Invalid shutdown state");

        DrainContext context;

        context.shutdown = &shutdown;

        context.readyEvent = CreateEventW(
            nullptr, TRUE, FALSE, nullptr
        );

        check(
            context.readyEvent != nullptr,
            "Admission test event creation failed"
        );

        HANDLE thread = nullptr;

        {
            ShutdownState::AdmissionGuard admission(
                &shutdown
            );

            check(
                admission.isAllowed(),
                "Running system rejected admission"
            );

            thread = reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    requestDrainThread,
                    &context,
                    0,
                    nullptr
                )
                );

            check(
                thread != nullptr,
                "Drain thread creation failed"
            );

            check(
                WaitForSingleObject(
                    context.readyEvent,
                    TEST_TIMEOUT_MS
                ) == WAIT_OBJECT_0,
                "Drain thread did not start"
            );

            check(
                WaitForSingleObject(thread, 50) ==
                WAIT_TIMEOUT,
                "Drain bypassed the active admission guard"
            );

            check(
                WaitForSingleObject(
                    shutdown.getDrainEvent(), 0
                ) == WAIT_TIMEOUT,
                "Drain event was signaled during admission"
            );
        }

        check(
            WaitForSingleObject(
                thread, TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Drain transition did not complete"
        );

        checkResult(
            context.error,
            "Concurrent drain request failed"
        );

        check(
            shutdown.getSnapshot().phase ==
            ShutdownPhase::DRAINING,
            "Incorrect shutdown phase after admission"
        );

        {
            ShutdownState::AdmissionGuard admission(
                &shutdown
            );

            check(
                !admission.isAllowed(),
                "Draining system accepted admission"
            );
        }

        {
            ShutdownState::AdmissionGuard diagnostic(
                nullptr
            );

            check(
                diagnostic.isAllowed(),
                "Standalone receiver admission was blocked"
            );
        }

        check(
            CloseHandle(thread) != FALSE,
            "Drain thread cleanup failed"
        );

        check(
            CloseHandle(context.readyEvent) != FALSE,
            "Admission test event cleanup failed"
        );

        checkResult(
            shutdown.beginStopping(),
            "Stopping transition failed"
        );

        checkResult(
            shutdown.markStopped(),
            "Shutdown completion failed"
        );

        std::cout
            << "[PASS] Atomic admission and drain synchronization test\n";
    }

    void testReceiverDrain()
    {
        ShutdownState shutdown;

        RequestRegistry requests;

        ConnectionHandoff handoff;

        TurReceiver tur(
            handoff,
            requests,
            shutdown,
            30000
        );

        check(shutdown.isValid(), "Invalid shutdown state");
        check(requests.isValid(), "Invalid request registry");

        checkResult(
            tur.start("127.0.0.1", 0),
            "TUR startup failed"
        );

        const uint16_t port = tur.getPort();

        check(
            port != 0 &&
            tur.getStatistics().acceptingConnections &&
            !tur.getStatistics().draining,
            "Incorrect initial TUR admission state"
        );

        TcpClient user;
        TcpClient pending;
        TcpClient worker;

        checkResult(
            user.connectTo("127.0.0.1", port),
            "User connection failed"
        );

        RegisterUrPayload userRegistration;

        sendChecked(user, userRegistration);

        waitUntil(
            tur,
            [&]()
            {
                return tur.getStatistics().activeUsers == 1;
            },
            "User registration timed out"
        );

        RequestPayload request;

        request.clientRequestId = 101;
        request.priority = Priority::HIGH;
        request.data = REQUEST_DATA;
        request.dataSize =
            static_cast<uint32_t>(sizeof(REQUEST_DATA));

        sendChecked(user, request);

        waitUntil(
            tur,
            [&]()
            {
                return tur.getStatistics().observedRequests == 1;
            },
            "Initial request admission timed out"
        );

        check(
            requests.size() == 1 &&
            requests.getQueueSize(Priority::HIGH) == 1,
            "Initial request was not queued"
        );

        checkResult(
            worker.connectTo("127.0.0.1", port),
            "Worker connection failed"
        );

        RegisterWrPayload workerRegistration;

        workerRegistration.workerId = 7;

        sendChecked(worker, workerRegistration);

        waitUntil(
            tur,
            [&]()
            {
                return tur.getStatistics().handedOffWorkers == 1 &&
                    handoff.size() == 1;
            },
            "Worker handoff timed out"
        );

        checkResult(
            pending.connectTo("127.0.0.1", port),
            "Pending connection failed"
        );

        waitUntil(
            tur,
            [&]()
            {
                return tur.getStatistics().pendingConnections == 1;
            },
            "Pending connection was not accepted"
        );

        // Start draining without stopping the receiver.
        checkResult(
            shutdown.requestDrain(),
            "Drain request failed"
        );

        waitUntil(
            tur,
            [&]()
            {
                const TurStatistics statistics =
                    tur.getStatistics();

                return statistics.draining &&
                    !statistics.acceptingConnections &&
                    statistics.pendingConnections == 0;
            },
            "TUR did not acknowledge draining"
        );

        const TurStatistics drained = tur.getStatistics();

        check(
            tur.getPort() == 0 &&
            drained.listeningPort == 0 &&
            drained.activeUsers == 1 &&
            drained.observedRequests == 1 &&
            drained.handedOffWorkers == 1 &&
            drained.rejectedConnections == 1,
            "Draining corrupted receiver state"
        );

        check(
            handoff.isSealed() &&
            handoff.size() == 1,
            "Draining lost a previously transferred worker"
        );

        // Confirm that the unregistered socket was closed.
        waitUntil(
            tur,
            [&]()
            {
                char byte = 0;

                const int received = recv(
                    pending.getSocket(),
                    &byte,
                    1,
                    0
                );

                if (received == 0)
                {
                    return true;
                }

                check(
                    received == SOCKET_ERROR,
                    "Unexpected pending connection data"
                );

                const int error = WSAGetLastError();

                if (error == WSAEWOULDBLOCK)
                {
                    return false;
                }

                check(
                    error == WSAECONNRESET ||
                    error == WSAECONNABORTED ||
                    error == WSAENOTCONN,
                    "Unexpected pending connection error"
                );

                return true;
            },
            "Pending socket remained open"
        );

        // No new TCP connection may reach the listener.
        TcpClient lateUser;

        check(
            lateUser.connectTo("127.0.0.1", port) != 0,
            "Draining listener accepted a new connection"
        );

        // A registered user attempts to submit another request.
        request.clientRequestId = 102;

        const std::size_t rejectedBytes =
            sendChecked(user, request);

        waitUntil(
            tur,
            [&]()
            {
                return tur.getStatistics()
                    .discardedBytesDuringDrain >= rejectedBytes;
            },
            "New request data was not discarded"
        );

        check(
            requests.size() == 1 &&
            requests.getQueueSize(Priority::HIGH) == 1 &&
            tur.getStatistics().observedRequests == 1 &&
            tur.getStatistics().activeUsers == 1,
            "Draining accepted a new request or closed the user"
        );

        RegisteredRequestInfo information;

        check(
            requests.getRequest(1, information) &&
            information.clientRequestId == 101 &&
            information.status == RequestStatus::QUEUED &&
            information.userConnected &&
            !information.responseSent,
            "Previously accepted request was corrupted"
        );

        // Complete the previously accepted request.
        PriorityScheduler scheduler;

        RequestReservation reservation;

        checkResult(
            requests.reserveNext(scheduler, reservation),
            "Draining request reservation failed"
        );

        check(
            reservation.lbRequestId == 1,
            "Incorrect draining request selected"
        );

        RequestAssignment assignment;

        checkResult(
            requests.startAssignment(
                reservation.lbRequestId,
                7,
                assignment),
            "Draining assignment failed"
        );

        uint8_t copiedData[sizeof(REQUEST_DATA)] = {};

        uint32_t copiedSize = 0;

        check(
            requests.copyRequestData(
                assignment.lbRequestId,
                copiedData,
                sizeof(copiedData),
                copiedSize),
            "Draining request data unavailable"
        );

        AssignPayload processing;

        processing.lbRequestId = assignment.lbRequestId;
        processing.attemptId = assignment.attemptId;
        processing.priority = assignment.priority;
        processing.data = copiedData;
        processing.dataSize = copiedSize;

        uint8_t resultData[RequestProcessor::RESULT_SIZE] = {};

        ResultPayload result;

        check(
            RequestProcessor::processAssignment(
                processing,
                resultData,
                sizeof(resultData),
                result),
            "Draining request processing failed"
        );

        checkResult(
            requests.completeAssignment(7, result),
            "Draining request completion failed"
        );

        // Act as the sole output consumer in this test.
        const ResponseDeliveryResult delivery =
            requests.deliverNextResponse(
                0, TEST_TIMEOUT_MS
            );

        check(
            delivery.status == ResponseDeliveryStatus::Sent &&
            delivery.lbRequestId == 1 &&
            delivery.clientRequestId == 101 &&
            delivery.bytesSent == 27 &&
            delivery.error == 0 &&
            delivery.shutdownError == 0,
            "Draining response delivery failed"
        );

        UserResponseReceiver receiver(user.getSocket());

        ReceivedUserResponse response;

        checkResult(
            receiver.receive(
                101,
                response,
                TEST_TIMEOUT_MS),
            "User did not receive the draining response"
        );

        check(
            response.clientRequestId == 101 &&
            response.status == ResponseStatus::SUCCESS &&
            response.summary.sampleCount == 5 &&
            response.summary.sum == 150 &&
            response.summary.minimum == 10 &&
            response.summary.maximum == 50 &&
            response.bytesReceived == 27,
            "Incorrect draining response"
        );

        check(
            requests.getRequest(1, information) &&
            information.status == RequestStatus::COMPLETED &&
            information.responseSent &&
            information.userConnected,
            "Draining completion metadata was corrupted"
        );

        check(
            requests.size() == 1 &&
            requests.getQueueSize(Priority::HIGH) == 0 &&
            requests.getResponseQueueSize() == 0,
            "Draining left unexpected queue entries"
        );

        std::cout
            << "       Accepted requests: 1\n"
            << "       Active users during drain: 1\n"
            << "       Rejected pending connections: 1\n"
            << "       Discarded incoming bytes: "
            << tur.getStatistics().discardedBytesDuringDrain
            << "\n"
            << "       Delivered responses: 1\n"
            << "       Result sum: " << response.summary.sum
            << "\n";

        // TUR must still detect user disconnections.
        checkResult(
            user.disconnect(),
            "User disconnection failed"
        );

        waitUntil(
            tur,
            [&]()
            {
                return tur.getStatistics().activeUsers == 0;
            },
            "Draining user disconnection was not observed"
        );

        check(
            requests.getRequest(1, information) &&
            !information.userConnected &&
            information.responseSent,
            "User disconnection corrupted completed request"
        );

        // Adopt the worker connection previously handed off to TWR.
        ConnectionContext* transferred = handoff.tryPop();

        check(
            transferred != nullptr &&
            transferred->workerId == 7 &&
            transferred->role == ConnectionRole::Worker,
            "Transferred worker connection was lost"
        );

        checkResult(
            transferred->close(),
            "Transferred worker cleanup failed"
        );

        delete transferred;

        checkResult(
            pending.disconnect(),
            "Pending client cleanup failed"
        );

        checkResult(
            worker.disconnect(),
            "Worker client cleanup failed"
        );

        checkResult(
            shutdown.beginStopping(),
            "Stopping transition failed"
        );

        checkResult(
            tur.stop(),
            "TUR final shutdown failed"
        );

        checkResult(
            shutdown.markStopped(),
            "Shutdown completion failed"
        );

        const TurStatistics final = tur.getStatistics();

        check(
            final.pendingConnections == 0 &&
            final.activeUsers == 0 &&
            !final.acceptingConnections &&
            final.listeningPort == 0 &&
            final.lastError == 0 &&
            handoff.isEmpty(),
            "TUR retained active resources"
        );

        checkResult(
            requests.getFatalError(),
            "Request registry failed during draining"
        );

        std::cout
            << "[PASS] TUR graceful drain and preserved response delivery test\n";
    }

    void testStartupAfterDrain()
    {
        ShutdownState shutdown;

        RequestRegistry requests;

        ConnectionHandoff handoff;

        TurReceiver tur(handoff, requests, shutdown);

        check(shutdown.isValid(), "Invalid shutdown state");

        checkResult(
            shutdown.requestDrain(),
            "Drain request failed"
        );

        check(
            tur.start("127.0.0.1", 0) == WSAESHUTDOWN,
            "TUR started after draining began"
        );

        check(
            tur.getPort() == 0 &&
            !tur.getStatistics().acceptingConnections &&
            tur.getStatistics().activeUsers == 0,
            "Rejected TUR startup created active resources"
        );

        checkResult(
            tur.stop(),
            "Inactive TUR cleanup failed"
        );

        checkResult(
            shutdown.beginStopping(),
            "Stopping transition failed"
        );

        checkResult(
            shutdown.markStopped(),
            "Shutdown completion failed"
        );

        std::cout
            << "[PASS] TUR startup after drain protection test\n";
    }
}

// Runs shutdown-aware TUR tests.
void runTurShutdownTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testAdmissionSynchronization();

    testReceiverDrain();

    testStartupAfterDrain();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout << "All TUR shutdown tests passed.\n";
}