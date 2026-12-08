#include "pch.h"

#include "RequestProcessor.h"
#include "Constants.h"

namespace
{
    // Writes a 32-bit integer in network byte order.
    void writeUint32(
        uint8_t* output,
        uint32_t value
    ) noexcept
    {
        output[0] =
            static_cast<uint8_t>(value >> 24);

        output[1] =
            static_cast<uint8_t>(value >> 16);

        output[2] =
            static_cast<uint8_t>(value >> 8);

        output[3] =
            static_cast<uint8_t>(value);
    }

    // Reads a 32-bit integer in network byte order.
    uint32_t readUint32(
        const uint8_t* input
    ) noexcept
    {
        return
            (static_cast<uint32_t>(input[0]) << 24) |
            (static_cast<uint32_t>(input[1]) << 16) |
            (static_cast<uint32_t>(input[2]) << 8) |
            static_cast<uint32_t>(input[3]);
    }

    // Checks the assignment before processing.
    bool isValidAssignment(
        const AssignPayload& assignment
    ) noexcept
    {
        if (assignment.lbRequestId == 0 ||
            assignment.attemptId == 0)
        {
            return false;
        }

        if (assignment.priority != Priority::HIGH &&
            assignment.priority != Priority::MEDIUM &&
            assignment.priority != Priority::LOW)
        {
            return false;
        }

        if (assignment.dataSize >
            Constants::MAX_REQUEST_DATA_SIZE)
        {
            return false;
        }

        if (assignment.dataSize > 0 &&
            assignment.data == nullptr)
        {
            return false;
        }

        return true;
    }

    // Validates decoded summary values.
    bool isValidSummary(
        const ProcessingSummary& summary
    ) noexcept
    {
        if (summary.sampleCount >
            Constants::MAX_REQUEST_DATA_SIZE)
        {
            return false;
        }

        // Empty input has a canonical empty summary.
        if (summary.sampleCount == 0)
        {
            return
                summary.sum == 0 &&
                summary.minimum == 0 &&
                summary.maximum == 0;
        }

        if (summary.minimum > summary.maximum)
        {
            return false;
        }

        if (summary.minimum == summary.maximum)
        {
            return summary.sum ==
                summary.sampleCount *
                summary.minimum;
        }

        // Different minimum and maximum values
        // require at least two samples.
        if (summary.sampleCount < 2)
        {
            return false;
        }

        const uint32_t remaining =
            summary.sampleCount - 2;

        const uint32_t minimumSum =
            summary.minimum +
            summary.maximum +
            remaining * summary.minimum;

        const uint32_t maximumSum =
            summary.minimum +
            summary.maximum +
            remaining * summary.maximum;

        return
            summary.sum >= minimumSum &&
            summary.sum <= maximumSum;
    }
}

namespace RequestProcessor
{
    // Processes binary samples and prepares a RESULT payload.
    bool processAssignment(
        const AssignPayload& assignment,
        uint8_t* output,
        std::size_t capacity,
        ResultPayload& result
    ) noexcept
    {
        // STEP 1: Validate input and output buffers.
        if (!isValidAssignment(assignment) ||
            output == nullptr ||
            capacity < RESULT_SIZE)
        {
            return false;
        }

        // STEP 2: Initialize the processing summary.
        ProcessingSummary summary;

        summary.sampleCount =
            assignment.dataSize;

        // STEP 3: Process all input samples.
        if (assignment.dataSize > 0)
        {
            summary.minimum =
                assignment.data[0];

            summary.maximum =
                assignment.data[0];

            for (uint32_t i = 0;
                i < assignment.dataSize;
                ++i)
            {
                const uint8_t sample =
                    assignment.data[i];

                summary.sum +=
                    static_cast<uint32_t>(sample);

                if (sample < summary.minimum)
                {
                    summary.minimum = sample;
                }

                if (sample > summary.maximum)
                {
                    summary.maximum = sample;
                }
            }
        }

        // STEP 4: Encode the processing result.
        writeUint32(
            output,
            summary.sampleCount
        );

        writeUint32(
            output + 4,
            summary.sum
        );

        output[8] =
            summary.minimum;

        output[9] =
            summary.maximum;

        // STEP 5: Preserve assignment identifiers.
        ResultPayload prepared;

        prepared.lbRequestId =
            assignment.lbRequestId;

        prepared.attemptId =
            assignment.attemptId;

        prepared.resultSize =
            static_cast<uint32_t>(
                RESULT_SIZE
                );

        prepared.result =
            output;

        result = prepared;

        return true;
    }

    // Decodes and validates a binary processing summary.
    bool decodeSummary(
        const uint8_t* data,
        std::size_t size,
        ProcessingSummary& summary
    ) noexcept
    {
        // STEP 1: Validate the encoded result size.
        if (data == nullptr ||
            size != RESULT_SIZE)
        {
            return false;
        }

        // STEP 2: Decode the result fields.
        ProcessingSummary decoded;

        decoded.sampleCount =
            readUint32(data);

        decoded.sum =
            readUint32(data + 4);

        decoded.minimum =
            data[8];

        decoded.maximum =
            data[9];

        // STEP 3: Validate decoded values.
        if (!isValidSummary(decoded))
        {
            return false;
        }

        // STEP 4: Return the validated summary.
        summary = decoded;

        return true;
    }
}