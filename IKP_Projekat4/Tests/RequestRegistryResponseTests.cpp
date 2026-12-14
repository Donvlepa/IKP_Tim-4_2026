#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>
#include <cstring>

#include "RequestRegistry.h"
#include "WinsockContext.h"
#include "SocketUtils.h"
#include "MessageIO.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
    constexpr uint64_t WORKER_ID = 7;

    constexpr DWORD TEST_TIMEOUT_MS = 5000;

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

    struct TcpPair
    {
        SOCKET listener = INVALID_SOCKET;
        SOCKET client = INVALID_SOCKET;
        SOCKET server = INVALID_SOCKET;

        TcpPair()
        {
            checkResult(
                SocketUtils::createTcpSocket(
                    listener),
                "Listener creation failed"
            );

            checkResult(
                SocketUtils::bindSocket(
                    listener,
                    "127.0.0.1",
                    0),
                "Listener binding failed"
            );

            checkResult(
                SocketUtils::listenSocket(
                    listener),
                "Listener startup failed"
            );

            uint16_t port = 0;

            checkResult(
                SocketUtils::getLocalPort(
                    listener,
                    port),
                "Local port retrieval failed"
            );

            checkResult(
                SocketUtils::createTcpSocket(
                    client),
                "Client creation failed"
            );

            checkResult(
                SocketUtils::connectSocket(
                    client,
                    "127.0.0.1",
                    port),
                "Client connection failed"
            );

            checkResult(
                SocketUtils::acceptSocket(
                    listener,
                    server),
                "Connection acceptance failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(
                    client,
                    true),
                "Client non-blocking setup failed"
            );

            checkResult(
                SocketUtils::setNonBlocking(
                    server,
                    true),
                "Server non-blocking setup failed"
            );

            checkResult(
                SocketUtils::closeSocket(
                    listener),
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

        TcpPair& operator=(
            const TcpPair&
            ) = delete;
    };

    RequestAssignment submitAndAssign(
        RequestRegistry& registry,
        SOCKET socketHandle,
        uint64_t sessionId,
        uint64_t clientRequestId,
        Priority priority = Priority::HIGH)
    {
        const uint8_t data[] =
        {
            10, 20, 30
        };

        RequestPayload request;

        request.clientRequestId =
            clientRequestId;

        request.priority =
            priority;

        request.data =
            data;

        request.dataSize =
            sizeof(data);

        uint64_t lbRequestId = 0;

        checkResult(
            registry.submit(
                socketHandle,
                sessionId,
                request,
                lbRequestId),
            "Request submission failed"
        );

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
                lbRequestId,
                WORKER_ID,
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

        result.result =
            data;

        result.resultSize =
            size;

        return result;
    }

    void completeRequest(
        RequestRegistry& registry,
        const RequestAssignment& assignment,
        const uint8_t* data,
        uint32_t size)
    {
        const ResultPayload result =
            makeResult(
                assignment,
                data,
                size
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
            registry.getRequest(
                id,
                information),
            "Request metadata unavailable"
        );

        return information;
    }

    void checkResponseSignals(
        RequestRegistry& registry,
        std::size_t expected)
    {
        check(
            registry.getResponseQueueSize() ==
            expected,
            "Incorrect response queue size"
        );

        HANDLE semaphore =
            registry.getResponsesSemaphore();

        check(
            semaphore != nullptr,
            "Response semaphore unavailable"
        );

        for (std::size_t i = 0;
            i < expected;
            ++i)
        {
            check(
                WaitForSingleObject(
                    semaphore,
                    0
                ) == WAIT_OBJECT_0,
                "Missing response semaphore signal"
            );
        }

        check(
            WaitForSingleObject(
                semaphore,
                0
            ) == WAIT_TIMEOUT,
            "Unexpected response semaphore signal"
        );

        if (expected > 0)
        {
            check(
                ReleaseSemaphore(
                    semaphore,
                    static_cast<LONG>(expected),
                    nullptr
                ) != FALSE,
                "Response semaphore restoration failed"
            );
        }
    }

    void checkIdle(
        RequestRegistry& registry)
    {
        const ResponseDeliveryResult delivery =
            registry.deliverNextResponse();

        check(
            delivery.status ==
            ResponseDeliveryStatus::Idle &&

            delivery.error == 0 &&
            delivery.bytesSent == 0 &&
            delivery.lbRequestId == 0,
            "Incorrect idle response delivery state"
        );

        checkResponseSignals(
            registry,
            0
        );
    }

    void receiveResponse(
        SOCKET socketHandle,
        MessageReceiver& receiver,
        uint64_t clientRequestId,
        const uint8_t* expected,
        uint32_t expectedSize)
    {
        const uint64_t started =
            GetTickCount64();

        while (true)
        {
            int socketError = 0;

            const ReceiveStatus status =
                receiver.receive(
                    socketHandle,
                    socketError
                );

            if (status ==
                ReceiveStatus::MessageReady)
            {
                break;
            }

            check(
                status ==
                ReceiveStatus::WouldBlock,
                "RESPONSE reception failed"
            );

            check(
                GetTickCount64() - started <
                TEST_TIMEOUT_MS,
                "RESPONSE reception timed out"
            );

            Sleep(1);
        }

        MessageHeader header = {};

        const uint8_t* payload = nullptr;

        check(
            receiver.getMessage(
                header,
                payload),
            "RESPONSE message unavailable"
        );

        check(
            header.type ==
            MessageType::RESPONSE &&

            header.version ==
            Constants::PROTOCOL_VERSION &&

            header.length ==
            Constants::RESPONSE_FIXED_SIZE +
            expectedSize,
            "Incorrect RESPONSE header"
        );

        ResponsePayload response;

        check(
            PayloadCodec::deserializeResponse(
                payload,
                header.length,
                response),
            "RESPONSE deserialization failed"
        );

        check(
            response.clientRequestId ==
            clientRequestId &&

            response.status ==
            ResponseStatus::SUCCESS &&

            response.resultSize ==
            expectedSize,
            "Incorrect RESPONSE metadata"
        );

        if (expectedSize > 0)
        {
            check(
                response.result != nullptr &&

                std::memcmp(
                    response.result,
                    expected,
                    expectedSize
                ) == 0,
                "Incorrect RESPONSE result data"
            );
        }

        check(
            receiver.consumeMessage(),
            "RESPONSE consumption failed"
        );
    }

    void checkNoMessage(
        SOCKET socketHandle,
        MessageReceiver& receiver)
    {
        int socketError = 0;

        check(
            receiver.receive(
                socketHandle,
                socketError
            ) == ReceiveStatus::WouldBlock,

            "Unexpected RESPONSE message"
        );
    }

    void testResponseQueue()
    {
        TcpPair connection;

        RequestRegistry registry;

        check(
            registry.isValid(),
            "Registry initialization failed"
        );

        checkIdle(registry);

        const RequestAssignment assignment =
            submitAndAssign(
                registry,
                connection.server,
                1,
                100
            );

        checkIdle(registry);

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

        checkResponseSignals(
            registry,
            1
        );

        check(
            registry.completeAssignment(
                WORKER_ID,
                result
            ) == WSAEINVAL,
            "Duplicate result accepted"
        );

        checkResponseSignals(
            registry,
            1
        );

        check(
            !getRequest(
                registry,
                assignment.lbRequestId
            ).responseSent,
            "Response marked as sent before delivery"
        );

        const ResponseDeliveryResult delivery =
            registry.deliverNextResponse();

        check(
            delivery.status ==
            ResponseDeliveryStatus::Sent &&

            delivery.lbRequestId ==
            assignment.lbRequestId &&

            delivery.clientRequestId == 100 &&

            delivery.userSessionId == 1 &&

            delivery.error == 0 &&

            delivery.shutdownError == 0 &&

            delivery.bytesSent ==
            Constants::HEADER_SIZE +
            Constants::RESPONSE_FIXED_SIZE +
            sizeof(data),
            "Incorrect successful delivery"
        );

        MessageReceiver receiver;

        receiveResponse(
            connection.client,
            receiver,
            100,
            data,
            sizeof(data)
        );

        check(
            getRequest(
                registry,
                assignment.lbRequestId
            ).responseSent,
            "Successful response was not recorded"
        );

        checkIdle(registry);

        checkNoMessage(
            connection.client,
            receiver
        );

        std::cout
            << "       RESPONSE bytes: "
            << delivery.bytesSent << "\n";

        std::cout
            << "[PASS] Response queue and semaphore test\n";
    }

    void testResponseCompletionOrder()
    {
        TcpPair connection;

        RequestRegistry registry;

        const RequestAssignment first =
            submitAndAssign(
                registry,
                connection.server,
                1,
                101
            );

        const RequestAssignment second =
            submitAndAssign(
                registry,
                connection.server,
                1,
                102
            );

        const uint8_t firstData[] =
        {
            10, 20, 30
        };

        const uint8_t secondData[] =
        {
            40, 50, 60, 70
        };

        completeRequest(
            registry,
            second,
            secondData,
            sizeof(secondData)
        );

        completeRequest(
            registry,
            first,
            firstData,
            sizeof(firstData)
        );

        checkResponseSignals(
            registry,
            2
        );

        MessageReceiver receiver;

        const ResponseDeliveryResult secondDelivery =
            registry.deliverNextResponse();

        check(
            secondDelivery.status ==
            ResponseDeliveryStatus::Sent &&

            secondDelivery.lbRequestId ==
            second.lbRequestId,
            "Incorrect first response queue item"
        );

        receiveResponse(
            connection.client,
            receiver,
            102,
            secondData,
            sizeof(secondData)
        );

        checkResponseSignals(
            registry,
            1
        );

        const ResponseDeliveryResult firstDelivery =
            registry.deliverNextResponse();

        check(
            firstDelivery.status ==
            ResponseDeliveryStatus::Sent &&

            firstDelivery.lbRequestId ==
            first.lbRequestId,
            "Incorrect second response queue item"
        );

        receiveResponse(
            connection.client,
            receiver,
            101,
            firstData,
            sizeof(firstData)
        );

        checkIdle(registry);

        check(
            getRequest(
                registry,
                first.lbRequestId
            ).responseSent &&

            getRequest(
                registry,
                second.lbRequestId
            ).responseSent,
            "Response completion flags missing"
        );

        std::cout
            << "[PASS] Response FIFO completion order test\n";
    }

    void testDisconnectedSession()
    {
        TcpPair connection;

        RequestRegistry registry;

        const RequestAssignment assignment =
            submitAndAssign(
                registry,
                connection.server,
                1,
                200
            );

        check(
            registry.markUserDisconnected(1) == 1,
            "User session invalidation failed"
        );

        const uint8_t data[] =
        {
            10, 20, 30
        };

        completeRequest(
            registry,
            assignment,
            data,
            sizeof(data)
        );

        checkResponseSignals(
            registry,
            1
        );

        const ResponseDeliveryResult delivery =
            registry.deliverNextResponse();

        check(
            delivery.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&

            delivery.lbRequestId ==
            assignment.lbRequestId &&

            delivery.error == 0 &&

            delivery.bytesSent == 0,
            "Disconnected user response was not skipped"
        );

        const RegisteredRequestInfo information =
            getRequest(
                registry,
                assignment.lbRequestId
            );

        check(
            information.status ==
            RequestStatus::COMPLETED &&

            !information.userConnected &&

            !information.responseSent,
            "Incorrect disconnected request state"
        );

        uint8_t output[sizeof(data)] = {};

        uint32_t bytesCopied = 0;

        check(
            registry.copyResultData(
                assignment.lbRequestId,
                output,
                sizeof(output),
                bytesCopied),
            "Disconnected user result was lost"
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

        MessageReceiver receiver;

        checkNoMessage(
            connection.client,
            receiver
        );

        checkIdle(registry);

        std::cout
            << "[PASS] Disconnected user response protection test\n";
    }

    void testReusedSocketIdentity()
    {
        TcpPair connection;

        RequestRegistry registry;

        const RequestAssignment oldAssignment =
            submitAndAssign(
                registry,
                connection.server,
                1,
                300
            );

        const uint8_t oldData[] =
        {
            10, 20, 30
        };

        completeRequest(
            registry,
            oldAssignment,
            oldData,
            sizeof(oldData)
        );

        check(
            registry.markUserDisconnected(1) == 1,
            "Old session invalidation failed"
        );

        // Simulate reuse of the same socket handle
        // by a different user session.
        const RequestAssignment newAssignment =
            submitAndAssign(
                registry,
                connection.server,
                2,
                300
            );

        const uint8_t newData[] =
        {
            40, 50, 60
        };

        completeRequest(
            registry,
            newAssignment,
            newData,
            sizeof(newData)
        );

        checkResponseSignals(
            registry,
            2
        );

        const ResponseDeliveryResult oldDelivery =
            registry.deliverNextResponse();

        check(
            oldDelivery.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&

            oldDelivery.userSessionId == 1,
            "Old user session response was not skipped"
        );

        MessageReceiver receiver;

        checkNoMessage(
            connection.client,
            receiver
        );

        const ResponseDeliveryResult newDelivery =
            registry.deliverNextResponse();

        check(
            newDelivery.status ==
            ResponseDeliveryStatus::Sent &&

            newDelivery.userSessionId == 2 &&

            newDelivery.lbRequestId ==
            newAssignment.lbRequestId,
            "New session response was not delivered"
        );

        receiveResponse(
            connection.client,
            receiver,
            300,
            newData,
            sizeof(newData)
        );

        check(
            !getRequest(
                registry,
                oldAssignment.lbRequestId
            ).responseSent &&

            getRequest(
                registry,
                newAssignment.lbRequestId
            ).responseSent,
            "Incorrect session response flags"
        );

        check(
            registry.markUserDisconnected(1) == 0,
            "Old session was invalidated twice"
        );

        check(
            getRequest(
                registry,
                newAssignment.lbRequestId
            ).userConnected,
            "Old session invalidation affected new session"
        );

        checkIdle(registry);

        std::cout
            << "[PASS] Reused user socket identity protection test\n";
    }

    void testMultipleUsers()
    {
        TcpPair firstConnection;

        TcpPair secondConnection;

        RequestRegistry registry;

        const RequestAssignment first =
            submitAndAssign(
                registry,
                firstConnection.server,
                1,
                500
            );

        const RequestAssignment second =
            submitAndAssign(
                registry,
                secondConnection.server,
                2,
                500
            );

        const uint8_t firstData[] =
        {
            1, 2, 3
        };

        const uint8_t secondData[] =
        {
            4, 5, 6
        };

        completeRequest(
            registry,
            first,
            firstData,
            sizeof(firstData)
        );

        completeRequest(
            registry,
            second,
            secondData,
            sizeof(secondData)
        );

        const ResponseDeliveryResult firstDelivery =
            registry.deliverNextResponse();

        check(
            firstDelivery.status ==
            ResponseDeliveryStatus::Sent &&

            firstDelivery.userSessionId == 1,
            "First user response delivery failed"
        );

        MessageReceiver firstReceiver;

        MessageReceiver secondReceiver;

        receiveResponse(
            firstConnection.client,
            firstReceiver,
            500,
            firstData,
            sizeof(firstData)
        );

        checkNoMessage(
            secondConnection.client,
            secondReceiver
        );

        const ResponseDeliveryResult secondDelivery =
            registry.deliverNextResponse();

        check(
            secondDelivery.status ==
            ResponseDeliveryStatus::Sent &&

            secondDelivery.userSessionId == 2,
            "Second user response delivery failed"
        );

        receiveResponse(
            secondConnection.client,
            secondReceiver,
            500,
            secondData,
            sizeof(secondData)
        );

        checkNoMessage(
            firstConnection.client,
            firstReceiver
        );

        checkIdle(registry);

        std::cout
            << "[PASS] Multiple user response routing test\n";
    }

    void testEmptyResponse()
    {
        TcpPair connection;

        RequestRegistry registry;

        const RequestAssignment assignment =
            submitAndAssign(
                registry,
                connection.server,
                1,
                600
            );

        completeRequest(
            registry,
            assignment,
            nullptr,
            0
        );

        const ResponseDeliveryResult delivery =
            registry.deliverNextResponse();

        check(
            delivery.status ==
            ResponseDeliveryStatus::Sent &&

            delivery.bytesSent ==
            Constants::HEADER_SIZE +
            Constants::RESPONSE_FIXED_SIZE,
            "Incorrect empty response delivery"
        );

        MessageReceiver receiver;

        receiveResponse(
            connection.client,
            receiver,
            600,
            nullptr,
            0
        );

        check(
            getRequest(
                registry,
                assignment.lbRequestId
            ).responseSent,
            "Empty response was not recorded"
        );

        checkIdle(registry);

        std::cout
            << "[PASS] Empty response delivery test\n";
    }

    void testMaximumResponse()
    {
        TcpPair connection;

        RequestRegistry registry;

        const RequestAssignment assignment =
            submitAndAssign(
                registry,
                connection.server,
                1,
                700
            );

        uint8_t data[
            Constants::MAX_RESULT_DATA_SIZE
        ];

        for (uint32_t i = 0;
            i < Constants::MAX_RESULT_DATA_SIZE;
            ++i)
        {
            data[i] =
                static_cast<uint8_t>(i % 256);
        }

        completeRequest(
            registry,
            assignment,
            data,
            sizeof(data)
        );

        const ResponseDeliveryResult delivery =
            registry.deliverNextResponse(
                0,
                TEST_TIMEOUT_MS
            );

        check(
            delivery.status ==
            ResponseDeliveryStatus::Sent &&

            delivery.bytesSent ==
            Constants::HEADER_SIZE +
            Constants::RESPONSE_FIXED_SIZE +
            sizeof(data),
            "Maximum response delivery failed"
        );

        MessageReceiver receiver;

        receiveResponse(
            connection.client,
            receiver,
            700,
            data,
            sizeof(data)
        );

        checkIdle(registry);

        std::cout
            << "       Maximum RESPONSE bytes: "
            << delivery.bytesSent << "\n";

        std::cout
            << "[PASS] Maximum response delivery test\n";
    }

    void testResponseSendFailure()
    {
        TcpPair failedConnection;

        TcpPair validConnection;

        RequestRegistry registry;

        const RequestAssignment first =
            submitAndAssign(
                registry,
                failedConnection.server,
                1,
                801
            );

        const RequestAssignment second =
            submitAndAssign(
                registry,
                failedConnection.server,
                1,
                802
            );

        const RequestAssignment third =
            submitAndAssign(
                registry,
                validConnection.server,
                2,
                803
            );

        const uint8_t data[] =
        {
            10, 20, 30
        };

        completeRequest(
            registry,
            first,
            data,
            sizeof(data)
        );

        completeRequest(
            registry,
            second,
            data,
            sizeof(data)
        );

        completeRequest(
            registry,
            third,
            data,
            sizeof(data)
        );

        checkResponseSignals(
            registry,
            3
        );

        check(
            shutdown(
                failedConnection.server,
                SD_SEND
            ) == 0,
            "Socket send shutdown failed"
        );

        const ResponseDeliveryResult failed =
            registry.deliverNextResponse();

        check(
            failed.status ==
            ResponseDeliveryStatus::TransportFailed &&

            failed.error != 0 &&

            failed.bytesSent == 0,
            "Response transport failure was not handled"
        );

        const RegisteredRequestInfo firstInfo =
            getRequest(
                registry,
                first.lbRequestId
            );

        const RegisteredRequestInfo secondInfo =
            getRequest(
                registry,
                second.lbRequestId
            );

        check(
            !firstInfo.userConnected &&
            !firstInfo.responseSent &&

            !secondInfo.userConnected &&
            !secondInfo.responseSent &&

            firstInfo.status ==
            RequestStatus::COMPLETED &&

            secondInfo.status ==
            RequestStatus::COMPLETED,
            "Failed session state was not invalidated"
        );

        const ResponseDeliveryResult skipped =
            registry.deliverNextResponse();

        check(
            skipped.status ==
            ResponseDeliveryStatus::SkippedDisconnected &&

            skipped.lbRequestId ==
            second.lbRequestId,
            "Second response was attempted on a failed session"
        );

        const ResponseDeliveryResult sent =
            registry.deliverNextResponse();

        check(
            sent.status ==
            ResponseDeliveryStatus::Sent &&

            sent.lbRequestId ==
            third.lbRequestId,
            "Unrelated user response was affected"
        );

        MessageReceiver receiver;

        receiveResponse(
            validConnection.client,
            receiver,
            803,
            data,
            sizeof(data)
        );

        check(
            registry.getFatalError() == 0,
            "Transport failure corrupted registry health"
        );

        checkIdle(registry);

        std::cout
            << "[PASS] Response send failure isolation test\n";
    }

    struct RaceContext
    {
        RequestRegistry* registry = nullptr;

        TcpPair* connection = nullptr;

        HANDLE startEvent = nullptr;

        ResponseDeliveryResult delivery;

        std::size_t disconnected = 0;

        int closeError = 0;
    };

    unsigned __stdcall deliveryThread(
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
            context->delivery.status =
                ResponseDeliveryStatus::Fatal;

            context->delivery.error =
                ERROR_INVALID_DATA;

            return 1;
        }

        context->delivery =
            context->registry->deliverNextResponse();

        return 0;
    }

    unsigned __stdcall disconnectThread(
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
            context->closeError =
                ERROR_INVALID_DATA;

            return 1;
        }

        // Follow the same invalidation-before-close
        // contract used by TUR.
        context->disconnected =
            context->registry->markUserDisconnected(1);

        context->closeError =
            SocketUtils::closeSocket(
                context->connection->server
            );

        return 0;
    }

    void testConcurrentResponseAndDisconnect()
    {
        constexpr uint32_t ITERATIONS = 32;

        uint32_t sentCount = 0;

        uint32_t skippedCount = 0;

        for (uint32_t i = 0;
            i < ITERATIONS;
            ++i)
        {
            TcpPair connection;

            RequestRegistry registry;

            const RequestAssignment assignment =
                submitAndAssign(
                    registry,
                    connection.server,
                    1,
                    900
                );

            const uint8_t data[] =
            {
                10, 20, 30
            };

            completeRequest(
                registry,
                assignment,
                data,
                sizeof(data)
            );

            RaceContext context;

            context.registry =
                &registry;

            context.connection =
                &connection;

            context.startEvent =
                CreateEventW(
                    nullptr,
                    TRUE,
                    FALSE,
                    nullptr
                );

            check(
                context.startEvent != nullptr,
                "Race event creation failed"
            );

            HANDLE threads[2] = {};

            threads[0] =
                reinterpret_cast<HANDLE>(
                    _beginthreadex(
                        nullptr,
                        0,
                        deliveryThread,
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
                        disconnectThread,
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
                SetEvent(
                    context.startEvent
                ) != FALSE,
                "Race start signal failed"
            );

            check(
                WaitForMultipleObjects(
                    2,
                    threads,
                    TRUE,
                    TEST_TIMEOUT_MS
                ) == WAIT_OBJECT_0,
                "Race thread join failed"
            );

            CloseHandle(threads[0]);

            CloseHandle(threads[1]);

            CloseHandle(context.startEvent);

            check(
                context.disconnected == 1 &&
                context.closeError == 0,

                "Concurrent socket closure failed"
            );

            const RegisteredRequestInfo information =
                getRequest(
                    registry,
                    assignment.lbRequestId
                );

            check(
                information.status ==
                RequestStatus::COMPLETED &&

                !information.userConnected,

                "Incorrect concurrent request state"
            );

            if (context.delivery.status ==
                ResponseDeliveryStatus::Sent)
            {
                ++sentCount;

                check(
                    information.responseSent &&
                    context.delivery.error == 0,

                    "Successful concurrent send was not recorded"
                );

                MessageReceiver receiver;

                receiveResponse(
                    connection.client,
                    receiver,
                    900,
                    data,
                    sizeof(data)
                );
            }
            else
            {
                ++skippedCount;

                check(
                    context.delivery.status ==
                    ResponseDeliveryStatus::SkippedDisconnected &&

                    !information.responseSent &&

                    context.delivery.bytesSent == 0 &&

                    context.delivery.error == 0,

                    "Response used an invalidated socket"
                );
            }

            check(
                registry.getFatalError() == 0,
                "Fatal error during response race"
            );

            checkIdle(registry);
        }

        check(
            sentCount + skippedCount ==
            ITERATIONS,
            "Incorrect response race outcome count"
        );

        std::cout
            << "       Race iterations: "
            << ITERATIONS << "\n"

            << "       Sent before disconnect: "
            << sentCount << "\n"

            << "       Skipped after disconnect: "
            << skippedCount << "\n";

        std::cout
            << "[PASS] Concurrent response and disconnect test\n";
    }

    void testInvalidConfiguration()
    {
        RequestRegistry invalidRegistry(0);

        check(
            !invalidRegistry.isValid(),

            "Invalid registry became active"
        );

        const ResponseDeliveryResult invalid =
            invalidRegistry.deliverNextResponse();

        check(
            invalid.status ==
            ResponseDeliveryStatus::Fatal &&

            invalid.error == WSAEINVAL,

            "Invalid registry response operation succeeded"
        );

        TcpPair connection;

        RequestRegistry registry;

        const RequestAssignment assignment =
            submitAndAssign(
                registry,
                connection.server,
                1,
                1000
            );

        completeRequest(
            registry,
            assignment,
            nullptr,
            0
        );

        const ResponseDeliveryResult zeroTimeout =
            registry.deliverNextResponse(
                0,
                0
            );

        check(
            zeroTimeout.status ==
            ResponseDeliveryStatus::Fatal &&

            zeroTimeout.error == WSAEINVAL,

            "Zero send timeout was accepted"
        );

        const ResponseDeliveryResult infiniteTimeout =
            registry.deliverNextResponse(
                0,
                INFINITE
            );

        check(
            infiniteTimeout.status ==
            ResponseDeliveryStatus::Fatal &&

            infiniteTimeout.error == WSAEINVAL,

            "Infinite send timeout was accepted"
        );

        checkResponseSignals(
            registry,
            1
        );

        const ResponseDeliveryResult valid =
            registry.deliverNextResponse();

        check(
            valid.status ==
            ResponseDeliveryStatus::Sent,

            "Valid delivery failed after invalid configuration"
        );

        MessageReceiver receiver;

        receiveResponse(
            connection.client,
            receiver,
            1000,
            nullptr,
            0
        );

        checkIdle(registry);

        std::cout
            << "[PASS] Invalid response configuration test\n";
    }
}

// Runs all request registry response tests.
void runRequestRegistryResponseTests()
{
    WinsockContext winsock;

    checkResult(
        winsock.initialize(),
        "Winsock initialization failed"
    );

    testResponseQueue();

    testResponseCompletionOrder();

    testDisconnectedSession();

    testReusedSocketIdentity();

    testMultipleUsers();

    testEmptyResponse();

    testMaximumResponse();

    testResponseSendFailure();

    testConcurrentResponseAndDisconnect();

    testInvalidConfiguration();

    checkResult(
        winsock.cleanup(),
        "Winsock cleanup failed"
    );

    std::cout
        << "All request registry response tests passed.\n";
}