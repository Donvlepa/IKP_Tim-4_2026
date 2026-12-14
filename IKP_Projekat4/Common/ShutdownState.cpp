#include "pch.h"

#include "ShutdownState.h"

namespace
{
    // Protects shared shutdown state.
    class ShutdownLockGuard
    {
    public:
        explicit ShutdownLockGuard(
            CRITICAL_SECTION& lock
        ) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~ShutdownLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        ShutdownLockGuard(
            const ShutdownLockGuard&
        ) = delete;

        ShutdownLockGuard& operator=(
            const ShutdownLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };
}

// Initializes shutdown notification resources.
ShutdownState::ShutdownState() noexcept
{
    InitializeCriticalSection(&lock_);

    // STEP 1: Create the draining notification event.
    drainEvent_ = CreateEventW(
        nullptr,
        TRUE,
        FALSE,
        nullptr
    );

    if (drainEvent_ == nullptr)
    {
        initializationError_ =
            static_cast<int>(GetLastError());

        return;
    }

    // STEP 2: Create the final stopping event.
    stoppingEvent_ = CreateEventW(
        nullptr,
        TRUE,
        FALSE,
        nullptr
    );

    if (stoppingEvent_ == nullptr)
    {
        initializationError_ =
            static_cast<int>(GetLastError());
    }
}

// Releases shutdown notification resources.
ShutdownState::~ShutdownState() noexcept
{
    if (stoppingEvent_ != nullptr)
    {
        CloseHandle(stoppingEvent_);

        stoppingEvent_ = nullptr;
    }

    if (drainEvent_ != nullptr)
    {
        CloseHandle(drainEvent_);

        drainEvent_ = nullptr;
    }

    DeleteCriticalSection(&lock_);
}

// Checks whether initialization completed successfully.
bool ShutdownState::isValid() const noexcept
{
    return initializationError_ == 0 &&
        drainEvent_ != nullptr &&
        stoppingEvent_ != nullptr;
}

// Returns the event initialization error.
int ShutdownState::getInitializationError() const noexcept
{
    return initializationError_;
}

// Returns a consistent state snapshot.
ShutdownSnapshot ShutdownState::getSnapshot() noexcept
{
    ShutdownLockGuard guard(lock_);

    return state_;
}

// Checks whether normal operation is still allowed.
bool ShutdownState::isRunning() noexcept
{
    ShutdownLockGuard guard(lock_);

    return isValid() &&
        state_.phase == ShutdownPhase::RUNNING;
}

// Requests graceful shutdown.
int ShutdownState::requestDrain() noexcept
{
    ShutdownLockGuard guard(lock_);

    if (!isValid())
    {
        return initializationError_ != 0
            ? initializationError_
            : WSAEINVAL;
    }

    // STEP 1: Treat repeated shutdown requests as no-ops.
    if (state_.phase != ShutdownPhase::RUNNING)
    {
        return 0;
    }

    // STEP 2: Capture the monotonic shutdown start time.
    const uint64_t startedAtMs = GetTickCount64();

    // STEP 3: Notify all waiting threads.
    if (!SetEvent(drainEvent_))
    {
        return static_cast<int>(GetLastError());
    }

    // STEP 4: Publish the new state while holding the lock.
    state_.drainStartedAtMs = startedAtMs;

    state_.phase = ShutdownPhase::DRAINING;

    return 0;
}

// Enters the request cancellation phase.
int ShutdownState::beginCancellation() noexcept
{
    ShutdownLockGuard guard(lock_);

    if (!isValid())
    {
        return initializationError_ != 0
            ? initializationError_
            : WSAEINVAL;
    }

    if (state_.phase == ShutdownPhase::CANCELLING)
    {
        return 0;
    }

    // Cancellation is permitted only after draining begins.
    if (state_.phase != ShutdownPhase::DRAINING)
    {
        return WSAEINVAL;
    }

    state_.phase = ShutdownPhase::CANCELLING;

    return 0;
}

// Enters the final thread stopping phase.
int ShutdownState::beginStopping() noexcept
{
    ShutdownLockGuard guard(lock_);

    if (!isValid())
    {
        return initializationError_ != 0
            ? initializationError_
            : WSAEINVAL;
    }

    if (state_.phase == ShutdownPhase::STOPPING ||
        state_.phase == ShutdownPhase::STOPPED)
    {
        return 0;
    }

    // Normal draining or cancellation must precede stopping.
    if (state_.phase != ShutdownPhase::DRAINING &&
        state_.phase != ShutdownPhase::CANCELLING)
    {
        return WSAEINVAL;
    }

    // Notify threads waiting for the final stopping phase.
    if (!SetEvent(stoppingEvent_))
    {
        return static_cast<int>(GetLastError());
    }

    state_.phase = ShutdownPhase::STOPPING;

    return 0;
}

// Marks the system as fully stopped.
int ShutdownState::markStopped() noexcept
{
    ShutdownLockGuard guard(lock_);

    if (!isValid())
    {
        return initializationError_ != 0
            ? initializationError_
            : WSAEINVAL;
    }

    if (state_.phase == ShutdownPhase::STOPPED)
    {
        return 0;
    }

    if (state_.phase != ShutdownPhase::STOPPING)
    {
        return WSAEINVAL;
    }

    // The coordinator must join all functional threads
    // before calling this method.
    state_.phase = ShutdownPhase::STOPPED;

    return 0;
}

// Returns the borrowed draining notification event.
HANDLE ShutdownState::getDrainEvent() const noexcept
{
    return drainEvent_;
}

// Returns the borrowed final stopping event.
HANDLE ShutdownState::getStoppingEvent() const noexcept
{
    return stoppingEvent_;
}