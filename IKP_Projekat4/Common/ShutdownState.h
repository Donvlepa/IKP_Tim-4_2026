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
//
// All threads using this object must finish before
// the object is destroyed.
class ShutdownState
{
public:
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