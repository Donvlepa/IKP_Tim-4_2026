#pragma once

#include <cstdint>
#include <cstddef>

#include "Payloads.h"

// Contains the result of processing binary samples.
struct ProcessingSummary
{
    uint32_t sampleCount = 0;
    uint32_t sum = 0;
    uint8_t minimum = 0;
    uint8_t maximum = 0;
};

// Implements deterministic request processing.
namespace RequestProcessor
{
    // Result format:
    // Sample count: 4 bytes
    // Sum:          4 bytes
    // Minimum:      1 byte
    // Maximum:      1 byte
    constexpr std::size_t RESULT_SIZE = 10;

    // Processes an assignment and encodes its result.
    // The output buffer is owned by the caller.
    // The result payload borrows the output buffer.
    // Outputs remain unchanged on failure.
    bool processAssignment(
        const AssignPayload& assignment,
        uint8_t* output,
        std::size_t capacity,
        ResultPayload& result
    ) noexcept;

    // Decodes a processing result from network byte order.
    // Leaves the summary unchanged on failure.
    bool decodeSummary(
        const uint8_t* data,
        std::size_t size,
        ProcessingSummary& summary
    ) noexcept;
}