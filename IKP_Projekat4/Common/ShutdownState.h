#pragma once

#include <winsock2.h>
#include <Windows.h>
#include <cstdint>

// Defines the Load Balancer shutdown lifecycle.
enum class ShutdownPhase
{
    RUNNING = 0,
    DRAINING = 1,
    CANCELLING = 2,
    STOPPING = 3,
    STOPPED = 4
};

// Contains a synchronized shutdown state snapshot.
struct ShutdownSnapshot
{
    ShutdownPhase phase = ShutdownPhase::RUNNING;
    uint64_t drainStartedAtMs = 0;
};

// Owns the shared shutdown state and notification events.
// All users must finish before this object is destroyed.
class ShutdownState
{
public:
    // Serializes admission operations with requestDrain().
    // Must be acquired and released on the same thread.
    // Do not change the shutdown phase while owning this guard.
    class AdmissionGuard
    {
    public:
        explicit AdmissionGuard(ShutdownState* state) noexcept
            : state_(state)
        {
            // A null state preserves standalone receiver mode.
            if (state_ != nullptr)
            {
                EnterCriticalSection(&state_->lock_);

                allowed_ =
                    state_->isValid() &&
                    state_->state_.phase == ShutdownPhase::RUNNING;
            }
        }

        ~AdmissionGuard() noexcept
        {
            if (state_ != nullptr)
            {
                LeaveCriticalSection(&state_->lock_);
            }
        }

        AdmissionGuard(const AdmissionGuard&) = delete;
        AdmissionGuard& operator=(const AdmissionGuard&) = delete;

        AdmissionGuard(AdmissionGuard&&) = delete;
        AdmissionGuard& operator=(AdmissionGuard&&) = delete;

        bool isAllowed() const noexcept
        {
            return allowed_;
        }

    private:
        ShutdownState* state_;
        bool allowed_ = true;
    };

    ShutdownState() noexcept;

    ~ShutdownState() noexcept;

    ShutdownState(const ShutdownState&) = delete;
    ShutdownState& operator=(const ShutdownState&) = delete;

    ShutdownState(ShutdownState&&) = delete;
    ShutdownState& operator=(ShutdownState&&) = delete;

    // Returns whether both notification events were created.
    bool isValid() const noexcept;

    int getInitializationError() const noexcept;

    // Returns a synchronized shutdown state snapshot.
    ShutdownSnapshot getSnapshot() noexcept;

    // Checks whether the system is still accepting new work.
    bool isRunning() noexcept;

    // Requests graceful shutdown.
    // Repeated requests preserve the original start time.
    int requestDrain() noexcept;

    // Enters cancellation after the draining deadline.
    int beginCancellation() noexcept;

    // Signals the final thread stopping phase.
    int beginStopping() noexcept;

    // Marks shutdown complete after all threads are joined.
    int markStopped() noexcept;

    // Returns borrowed, wait-only event handles.
    // Callers must not close, reset or signal these events.
    HANDLE getDrainEvent() const noexcept;

    HANDLE getStoppingEvent() const noexcept;

private:
    CRITICAL_SECTION lock_;

    ShutdownSnapshot state_;

    HANDLE drainEvent_ = nullptr;
    HANDLE stoppingEvent_ = nullptr;

    int initializationError_ = 0;
};