#include <winsock2.h>
#include <Windows.h>
#include <process.h>

#include <iostream>
#include <cstdlib>

#include "ShutdownState.h"
#include "TestSuites.h"

namespace
{
    constexpr DWORD TEST_TIMEOUT_MS = 5000;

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

    void checkInitialization(ShutdownState& shutdown)
    {
        check(
            shutdown.isValid() &&
            shutdown.getInitializationError() == 0 &&
            shutdown.getDrainEvent() != nullptr &&
            shutdown.getStoppingEvent() != nullptr,
            "Shutdown state initialization failed"
        );
    }

    void checkPhase(
        ShutdownState& shutdown,
        ShutdownPhase expected)
    {
        check(
            shutdown.getSnapshot().phase == expected,
            "Incorrect shutdown phase"
        );
    }

    void checkEvent(HANDLE event, bool signaled)
    {
        const DWORD expected =
            signaled ? WAIT_OBJECT_0 : WAIT_TIMEOUT;

        check(
            WaitForSingleObject(event, 0) == expected,
            "Incorrect shutdown event state"
        );
    }

    void testInitialState()
    {
        ShutdownState shutdown;

        checkInitialization(shutdown);

        const ShutdownSnapshot snapshot =
            shutdown.getSnapshot();

        check(
            snapshot.phase == ShutdownPhase::RUNNING &&
            snapshot.drainStartedAtMs == 0 &&
            shutdown.isRunning(),
            "Incorrect initial shutdown state"
        );

        checkEvent(shutdown.getDrainEvent(), false);
        checkEvent(shutdown.getStoppingEvent(), false);

        std::cout
            << "[PASS] Initial shutdown state test\n";
    }

    void testRepeatedDrainRequest()
    {
        ShutdownState shutdown;

        checkInitialization(shutdown);

        const uint64_t before = GetTickCount64();

        checkResult(
            shutdown.requestDrain(),
            "Drain request failed"
        );

        const ShutdownSnapshot first =
            shutdown.getSnapshot();

        check(
            first.phase == ShutdownPhase::DRAINING &&
            first.drainStartedAtMs >= before &&
            first.drainStartedAtMs <= GetTickCount64() &&
            !shutdown.isRunning(),
            "Incorrect draining state"
        );

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), false);

        Sleep(20);

        for (int i = 0; i < 10; ++i)
        {
            checkResult(
                shutdown.requestDrain(),
                "Repeated drain request failed"
            );
        }

        const ShutdownSnapshot repeated =
            shutdown.getSnapshot();

        check(
            repeated.phase == ShutdownPhase::DRAINING &&
            repeated.drainStartedAtMs ==
            first.drainStartedAtMs,
            "Repeated drain changed the shutdown deadline"
        );

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), false);

        std::cout
            << "[PASS] Repeated shutdown request protection test\n";
    }

    void testNormalShutdown()
    {
        ShutdownState shutdown;

        checkInitialization(shutdown);

        checkResult(
            shutdown.requestDrain(),
            "Drain request failed"
        );

        const uint64_t started =
            shutdown.getSnapshot().drainStartedAtMs;

        checkPhase(shutdown, ShutdownPhase::DRAINING);

        checkResult(
            shutdown.beginStopping(),
            "Stopping transition failed"
        );

        checkPhase(shutdown, ShutdownPhase::STOPPING);

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), true);

        checkResult(
            shutdown.beginStopping(),
            "Repeated stopping transition failed"
        );

        checkResult(
            shutdown.requestDrain(),
            "Drain request during stopping failed"
        );

        checkPhase(shutdown, ShutdownPhase::STOPPING);

        checkResult(
            shutdown.markStopped(),
            "Stopped transition failed"
        );

        checkResult(
            shutdown.markStopped(),
            "Repeated stopped transition failed"
        );

        checkResult(
            shutdown.requestDrain(),
            "Drain request after shutdown failed"
        );

        const ShutdownSnapshot final =
            shutdown.getSnapshot();

        check(
            final.phase == ShutdownPhase::STOPPED &&
            final.drainStartedAtMs == started &&
            !shutdown.isRunning(),
            "Incorrect final shutdown state"
        );

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), true);

        std::cout
            << "       RUNNING -> DRAINING -> STOPPING -> STOPPED\n";

        std::cout
            << "[PASS] Normal shutdown lifecycle test\n";
    }

    void testCancellationShutdown()
    {
        ShutdownState shutdown;

        checkInitialization(shutdown);

        checkResult(
            shutdown.requestDrain(),
            "Drain request failed"
        );

        const uint64_t started =
            shutdown.getSnapshot().drainStartedAtMs;

        checkResult(
            shutdown.beginCancellation(),
            "Cancellation transition failed"
        );

        checkPhase(
            shutdown,
            ShutdownPhase::CANCELLING
        );

        checkResult(
            shutdown.beginCancellation(),
            "Repeated cancellation transition failed"
        );

        checkResult(
            shutdown.requestDrain(),
            "Drain request during cancellation failed"
        );

        checkPhase(
            shutdown,
            ShutdownPhase::CANCELLING
        );

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), false);

        checkResult(
            shutdown.beginStopping(),
            "Stopping after cancellation failed"
        );

        checkPhase(shutdown, ShutdownPhase::STOPPING);

        checkResult(
            shutdown.markStopped(),
            "Shutdown completion failed"
        );

        check(
            shutdown.getSnapshot().phase ==
            ShutdownPhase::STOPPED &&

            shutdown.getSnapshot().drainStartedAtMs ==
            started,

            "Cancellation changed the shutdown start time"
        );

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), true);

        std::cout
            << "       RUNNING -> DRAINING -> CANCELLING"
            << " -> STOPPING -> STOPPED\n";

        std::cout
            << "[PASS] Cancellation shutdown lifecycle test\n";
    }

    void testInvalidTransitions()
    {
        ShutdownState shutdown;

        checkInitialization(shutdown);

        check(
            shutdown.beginCancellation() == WSAEINVAL,
            "Cancellation accepted before draining"
        );

        check(
            shutdown.beginStopping() == WSAEINVAL,
            "Stopping accepted before draining"
        );

        check(
            shutdown.markStopped() == WSAEINVAL,
            "Stopped state accepted before stopping"
        );

        checkPhase(shutdown, ShutdownPhase::RUNNING);

        checkEvent(shutdown.getDrainEvent(), false);
        checkEvent(shutdown.getStoppingEvent(), false);

        checkResult(
            shutdown.requestDrain(),
            "Drain request failed"
        );

        check(
            shutdown.markStopped() == WSAEINVAL,
            "Stopped state accepted during draining"
        );

        checkResult(
            shutdown.beginCancellation(),
            "Cancellation transition failed"
        );

        check(
            shutdown.markStopped() == WSAEINVAL,
            "Stopped state accepted during cancellation"
        );

        checkResult(
            shutdown.beginStopping(),
            "Stopping transition failed"
        );

        check(
            shutdown.beginCancellation() == WSAEINVAL,
            "Backward cancellation transition accepted"
        );

        checkResult(
            shutdown.markStopped(),
            "Stopped transition failed"
        );

        check(
            shutdown.beginCancellation() == WSAEINVAL,
            "Cancellation accepted after shutdown"
        );

        checkPhase(shutdown, ShutdownPhase::STOPPED);

        std::cout
            << "[PASS] Invalid shutdown transition protection test\n";
    }

    struct DrainContext
    {
        ShutdownState* shutdown = nullptr;

        HANDLE startEvent = nullptr;

        int error = 0;

        ShutdownSnapshot snapshot;
    };

    unsigned __stdcall drainThread(void* parameter)
    {
        DrainContext* context =
            static_cast<DrainContext*>(parameter);

        if (WaitForSingleObject(
            context->startEvent,
            TEST_TIMEOUT_MS
        ) != WAIT_OBJECT_0)
        {
            context->error = ERROR_INVALID_DATA;

            return 1;
        }

        context->error =
            context->shutdown->requestDrain();

        context->snapshot =
            context->shutdown->getSnapshot();

        return context->error == 0 ? 0 : 1;
    }

    void testConcurrentDrainRequests()
    {
        constexpr DWORD THREAD_COUNT = 8;

        ShutdownState shutdown;

        checkInitialization(shutdown);

        HANDLE startEvent = CreateEventW(
            nullptr, TRUE, FALSE, nullptr
        );

        check(
            startEvent != nullptr,
            "Concurrent drain event creation failed"
        );

        DrainContext contexts[THREAD_COUNT];

        HANDLE threads[THREAD_COUNT] = {};

        for (DWORD i = 0; i < THREAD_COUNT; ++i)
        {
            contexts[i].shutdown = &shutdown;

            contexts[i].startEvent = startEvent;

            threads[i] = reinterpret_cast<HANDLE>(
                _beginthreadex(
                    nullptr,
                    0,
                    drainThread,
                    &contexts[i],
                    0,
                    nullptr
                )
                );

            check(
                threads[i] != nullptr,
                "Concurrent drain thread creation failed"
            );
        }

        check(
            SetEvent(startEvent) != FALSE,
            "Concurrent drain start failed"
        );

        check(
            WaitForMultipleObjects(
                THREAD_COUNT,
                threads,
                TRUE,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Concurrent drain requests timed out"
        );

        const ShutdownSnapshot final =
            shutdown.getSnapshot();

        for (DWORD i = 0; i < THREAD_COUNT; ++i)
        {
            checkResult(
                contexts[i].error,
                "Concurrent drain request failed"
            );

            check(
                contexts[i].snapshot.phase ==
                ShutdownPhase::DRAINING &&

                contexts[i].snapshot.drainStartedAtMs ==
                final.drainStartedAtMs,

                "Concurrent shutdown changed the start time"
            );

            check(
                CloseHandle(threads[i]) != FALSE,
                "Concurrent drain thread cleanup failed"
            );
        }

        check(
            CloseHandle(startEvent) != FALSE,
            "Concurrent drain event cleanup failed"
        );

        checkPhase(shutdown, ShutdownPhase::DRAINING);

        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), false);

        checkResult(
            shutdown.beginStopping(),
            "Concurrent shutdown stopping failed"
        );

        checkResult(
            shutdown.markStopped(),
            "Concurrent shutdown completion failed"
        );

        std::cout
            << "       Concurrent shutdown requests: "
            << THREAD_COUNT << "\n";

        std::cout
            << "[PASS] Concurrent shutdown request synchronization test\n";
    }

    struct NotificationContext
    {
        ShutdownState* shutdown = nullptr;

        HANDLE drainObservedEvent = nullptr;

        int error = 0;
    };

    unsigned __stdcall notificationThread(void* parameter)
    {
        NotificationContext* context =
            static_cast<NotificationContext*>(parameter);

        ShutdownState& shutdown = *context->shutdown;

        if (WaitForSingleObject(
            shutdown.getDrainEvent(),
            TEST_TIMEOUT_MS
        ) != WAIT_OBJECT_0)
        {
            context->error = ERROR_INVALID_DATA;
            return 1;
        }

        if (shutdown.getSnapshot().phase !=
            ShutdownPhase::DRAINING)
        {
            context->error = ERROR_INVALID_DATA;
            return 1;
        }

        if (!SetEvent(context->drainObservedEvent))
        {
            context->error =
                static_cast<int>(GetLastError());

            return 1;
        }

        if (WaitForSingleObject(
            shutdown.getStoppingEvent(),
            TEST_TIMEOUT_MS
        ) != WAIT_OBJECT_0)
        {
            context->error = ERROR_INVALID_DATA;
            return 1;
        }

        if (shutdown.getSnapshot().phase !=
            ShutdownPhase::STOPPING)
        {
            context->error = ERROR_INVALID_DATA;
            return 1;
        }

        return 0;
    }

    void testShutdownNotifications()
    {
        ShutdownState shutdown;

        checkInitialization(shutdown);

        NotificationContext context;

        context.shutdown = &shutdown;

        context.drainObservedEvent = CreateEventW(
            nullptr, TRUE, FALSE, nullptr
        );

        check(
            context.drainObservedEvent != nullptr,
            "Notification acknowledgment event creation failed"
        );

        HANDLE thread = reinterpret_cast<HANDLE>(
            _beginthreadex(
                nullptr,
                0,
                notificationThread,
                &context,
                0,
                nullptr
            )
            );

        check(
            thread != nullptr,
            "Notification thread creation failed"
        );

        checkResult(
            shutdown.requestDrain(),
            "Drain notification failed"
        );

        check(
            WaitForSingleObject(
                context.drainObservedEvent,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Drain notification was not observed"
        );

        check(
            WaitForSingleObject(thread, 0) ==
            WAIT_TIMEOUT,
            "Drain notification incorrectly stopped the thread"
        );

        checkResult(
            shutdown.beginStopping(),
            "Stopping notification failed"
        );

        check(
            WaitForSingleObject(
                thread,
                TEST_TIMEOUT_MS
            ) == WAIT_OBJECT_0,
            "Stopping notification was not observed"
        );

        checkResult(
            context.error,
            "Notification thread failed"
        );

        check(
            CloseHandle(thread) != FALSE,
            "Notification thread cleanup failed"
        );

        check(
            CloseHandle(context.drainObservedEvent) != FALSE,
            "Notification event cleanup failed"
        );

        checkResult(
            shutdown.markStopped(),
            "Shutdown completion failed"
        );

        // Both events remain signaled for later observers.
        checkEvent(shutdown.getDrainEvent(), true);
        checkEvent(shutdown.getDrainEvent(), true);

        checkEvent(shutdown.getStoppingEvent(), true);
        checkEvent(shutdown.getStoppingEvent(), true);

        std::cout
            << "[PASS] Shutdown event notification test\n";
    }
}

// Runs shared shutdown state tests.
void runShutdownStateTests()
{
    testInitialState();

    testRepeatedDrainRequest();

    testNormalShutdown();

    testCancellationShutdown();

    testInvalidTransitions();

    testConcurrentDrainRequests();

    testShutdownNotifications();

    std::cout
        << "All shutdown state tests passed.\n";
}