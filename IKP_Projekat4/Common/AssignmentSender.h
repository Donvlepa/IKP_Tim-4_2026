
#pragma once

#include <winsock2.h>

#include <cstdint>
#include <cstddef>

#include "WorkerRegistry.h"
#include "Payloads.h"

// Contains the outcome of an ASSIGN send operation.
struct AssignmentSendResult
{
    int error = 0;

    std::size_t bytesSent = 0;

    bool transportFailed = false;

    int shutdownError = 0;
};

// Provides protected ASSIGN delivery for a worker reservation.
// The same thread must acquire, use and release this object.
class AssignmentSender
{
public:
    AssignmentSender() noexcept = default;

    ~AssignmentSender() noexcept = default;

    AssignmentSender(
        const AssignmentSender&
    ) = delete;

    AssignmentSender& operator=(
        const AssignmentSender&
        ) = delete;

    AssignmentSender(
        AssignmentSender&&
    ) = delete;

    AssignmentSender& operator=(
        AssignmentSender&&
        ) = delete;

    // Acquires protected access to the reserved worker.
    int acquire(
        WorkerRegistry& registry,
        const WorkerReservation& reservation
    ) noexcept;

    // Sends one ASSIGN message during the active lease.
    // Invalid payloads do not consume the send attempt.
    // A transport failure makes the connection unusable.
    AssignmentSendResult send(
        const AssignPayload& payload,
        uint32_t timeoutMs = 2000
    );

    // Checks whether protected socket access is active.
    bool isActive() const noexcept;

    // Releases socket access, not the worker reservation.
    void release() noexcept;

private:
    WorkerSendLease lease_;

    WorkerReservation reservation_;

    bool attempted_ = false;
};
