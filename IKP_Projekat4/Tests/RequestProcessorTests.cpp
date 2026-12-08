#include <iostream>
#include <cstdlib>
#include <cstring>

#include "RequestProcessor.h"
#include "PayloadCodec.h"
#include "Constants.h"
#include "TestSuites.h"

namespace
{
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

    AssignPayload makeAssignment(
        const uint8_t* data,
        uint32_t size,
        Priority priority = Priority::HIGH)
    {
        AssignPayload assignment;

        assignment.lbRequestId = 123;
        assignment.attemptId = 1;
        assignment.priority = priority;
        assignment.data = data;
        assignment.dataSize = size;

        return assignment;
    }

    void testBasicProcessing()
    {
        const uint8_t data[] =
        {
            10, 20, 30, 40, 50
        };

        const uint8_t expected[] =
        {
            0, 0, 0, 5,
            0, 0, 0, 150,
            10, 50
        };

        AssignPayload assignment =
            makeAssignment(
                data,
                sizeof(data)
            );

        uint8_t output[
            RequestProcessor::RESULT_SIZE
        ] = {};

            ResultPayload result;

            check(
                RequestProcessor::processAssignment(
                    assignment,
                    output,
                    sizeof(output),
                    result),
                "Request processing failed"
            );

            check(
                result.lbRequestId ==
                assignment.lbRequestId &&

                result.attemptId ==
                assignment.attemptId &&

                result.result == output &&

                result.resultSize ==
                RequestProcessor::RESULT_SIZE,
                "Incorrect RESULT metadata"
            );

            check(
                std::memcmp(
                    output,
                    expected,
                    sizeof(expected)
                ) == 0,
                "Incorrect encoded result"
            );

            ProcessingSummary summary;

            check(
                RequestProcessor::decodeSummary(
                    result.result,
                    result.resultSize,
                    summary),
                "Result decoding failed"
            );

            check(
                summary.sampleCount == 5 &&
                summary.sum == 150 &&
                summary.minimum == 10 &&
                summary.maximum == 50,
                "Incorrect processing summary"
            );

            std::cout
                << "       Samples: "
                << summary.sampleCount << "\n"
                << "       Sum: "
                << summary.sum << "\n"
                << "       Minimum: "
                << static_cast<int>(
                    summary.minimum) << "\n"
                << "       Maximum: "
                << static_cast<int>(
                    summary.maximum) << "\n";

            std::cout
                << "[PASS] Basic request processing test\n";
    }

    void testAllPriorities()
    {
        const uint8_t data[] =
        {
            0, 255, 100, 50
        };

        const Priority priorities[] =
        {
            Priority::HIGH,
            Priority::MEDIUM,
            Priority::LOW
        };

        for (int i = 0; i < 3; ++i)
        {
            AssignPayload assignment =
                makeAssignment(
                    data,
                    sizeof(data),
                    priorities[i]
                );

            uint8_t output[
                RequestProcessor::RESULT_SIZE
            ] = {};

                ResultPayload result;

                check(
                    RequestProcessor::processAssignment(
                        assignment,
                        output,
                        sizeof(output),
                        result),
                    "Priority processing failed"
                );

                ProcessingSummary summary;

                check(
                    RequestProcessor::decodeSummary(
                        result.result,
                        result.resultSize,
                        summary),
                    "Priority result decoding failed"
                );

                check(
                    summary.sampleCount == 4 &&
                    summary.sum == 405 &&
                    summary.minimum == 0 &&
                    summary.maximum == 255,
                    "Incorrect priority processing result"
                );
        }

        std::cout
            << "[PASS] Processing all priorities test\n";
    }

    void testEmptyData()
    {
        AssignPayload assignment =
            makeAssignment(
                nullptr,
                0
            );

        uint8_t output[
            RequestProcessor::RESULT_SIZE
        ];

        std::memset(
            output,
            0xFF,
            sizeof(output)
        );

        ResultPayload result;

        check(
            RequestProcessor::processAssignment(
                assignment,
                output,
                sizeof(output),
                result),
            "Empty assignment processing failed"
        );

        ProcessingSummary summary;

        check(
            RequestProcessor::decodeSummary(
                result.result,
                result.resultSize,
                summary),
            "Empty result decoding failed"
        );

        check(
            summary.sampleCount == 0 &&
            summary.sum == 0 &&
            summary.minimum == 0 &&
            summary.maximum == 0,
            "Incorrect empty processing summary"
        );

        std::cout
            << "[PASS] Empty request processing test\n";
    }

    void testMaximumData()
    {
        uint8_t data[
            Constants::MAX_REQUEST_DATA_SIZE
        ];

        std::memset(
            data,
            255,
            sizeof(data)
        );

        AssignPayload assignment =
            makeAssignment(
                data,
                sizeof(data)
            );

        uint8_t output[
            RequestProcessor::RESULT_SIZE
        ] = {};

            ResultPayload result;

            check(
                RequestProcessor::processAssignment(
                    assignment,
                    output,
                    sizeof(output),
                    result),
                "Maximum data processing failed"
            );

            ProcessingSummary summary;

            check(
                RequestProcessor::decodeSummary(
                    result.result,
                    result.resultSize,
                    summary),
                "Maximum result decoding failed"
            );

            check(
                summary.sampleCount ==
                Constants::MAX_REQUEST_DATA_SIZE &&

                summary.sum ==
                Constants::MAX_REQUEST_DATA_SIZE *
                255U &&

                summary.minimum == 255 &&
                summary.maximum == 255,
                "Incorrect maximum processing result"
            );

            std::cout
                << "       Processed bytes: "
                << summary.sampleCount << "\n";

            std::cout
                << "[PASS] Maximum request processing test\n";
    }

    void testRepeatedAssignment()
    {
        const uint8_t data[] =
        {
            12, 30, 45, 60, 90
        };

        AssignPayload assignment =
            makeAssignment(
                data,
                sizeof(data)
            );

        uint8_t firstOutput[
            RequestProcessor::RESULT_SIZE
        ] = {};

            uint8_t secondOutput[
                RequestProcessor::RESULT_SIZE
            ] = {};

                ResultPayload firstResult;
                ResultPayload secondResult;

                check(
                    RequestProcessor::processAssignment(
                        assignment,
                        firstOutput,
                        sizeof(firstOutput),
                        firstResult),
                    "First processing attempt failed"
                );

                assignment.attemptId = 2;

                check(
                    RequestProcessor::processAssignment(
                        assignment,
                        secondOutput,
                        sizeof(secondOutput),
                        secondResult),
                    "Second processing attempt failed"
                );

                check(
                    firstResult.lbRequestId ==
                    secondResult.lbRequestId &&

                    firstResult.attemptId == 1 &&
                    secondResult.attemptId == 2,
                    "Incorrect processing attempt identifiers"
                );

                check(
                    firstResult.resultSize ==
                    secondResult.resultSize &&

                    std::memcmp(
                        firstOutput,
                        secondOutput,
                        sizeof(firstOutput)
                    ) == 0,
                    "Repeated processing changed the result"
                );

                std::cout
                    << "[PASS] Deterministic repeated processing test\n";
    }

    void testInvalidAssignment()
    {
        const uint8_t data[] =
        {
            10, 20, 30
        };

        const AssignPayload valid =
            makeAssignment(
                data,
                sizeof(data)
            );

        uint8_t output[
            RequestProcessor::RESULT_SIZE
        ];

        uint8_t original[
            RequestProcessor::RESULT_SIZE
        ];

        std::memset(
            output,
            0xAB,
            sizeof(output)
        );

        std::memcpy(
            original,
            output,
            sizeof(output)
        );

        ResultPayload result;

        result.lbRequestId = 999;
        result.attemptId = 99;
        result.resultSize = 1;
        result.result = data;

        AssignPayload invalid = valid;

        invalid.lbRequestId = 0;

        check(
            !RequestProcessor::processAssignment(
                invalid,
                output,
                sizeof(output),
                result),
            "Zero request ID was accepted"
        );

        invalid = valid;
        invalid.attemptId = 0;

        check(
            !RequestProcessor::processAssignment(
                invalid,
                output,
                sizeof(output),
                result),
            "Zero attempt ID was accepted"
        );

        invalid = valid;

        invalid.priority =
            static_cast<Priority>(255);

        check(
            !RequestProcessor::processAssignment(
                invalid,
                output,
                sizeof(output),
                result),
            "Invalid priority was accepted"
        );

        invalid = valid;
        invalid.data = nullptr;

        check(
            !RequestProcessor::processAssignment(
                invalid,
                output,
                sizeof(output),
                result),
            "Missing input buffer was accepted"
        );

        invalid = valid;

        invalid.dataSize =
            Constants::MAX_REQUEST_DATA_SIZE + 1;

        check(
            !RequestProcessor::processAssignment(
                invalid,
                output,
                sizeof(output),
                result),
            "Oversized assignment was accepted"
        );

        check(
            !RequestProcessor::processAssignment(
                valid,
                nullptr,
                sizeof(output),
                result),
            "Null output buffer was accepted"
        );

        check(
            !RequestProcessor::processAssignment(
                valid,
                output,
                sizeof(output) - 1,
                result),
            "Insufficient output capacity was accepted"
        );

        check(
            result.lbRequestId == 999 &&
            result.attemptId == 99 &&
            result.resultSize == 1 &&
            result.result == data,
            "Invalid processing modified result metadata"
        );

        check(
            std::memcmp(
                original,
                output,
                sizeof(output)
            ) == 0,
            "Invalid processing modified output buffer"
        );

        std::cout
            << "[PASS] Invalid assignment processing test\n";
    }

    void testInvalidSummary()
    {
        ProcessingSummary summary;

        summary.sampleCount = 100;
        summary.sum = 500;
        summary.minimum = 1;
        summary.maximum = 10;

        const uint8_t invalidRange[] =
        {
            0, 0, 0, 2,
            0, 0, 0, 30,
            20, 10
        };

        const uint8_t invalidSum[] =
        {
            0, 0, 0, 2,
            0, 0, 0, 10,
            10, 20
        };

        const uint8_t invalidEmpty[] =
        {
            0, 0, 0, 0,
            0, 0, 0, 1,
            0, 0
        };

        const uint8_t invalidSingle[] =
        {
            0, 0, 0, 1,
            0, 0, 0, 10,
            10, 20
        };

        const uint8_t invalidEqual[] =
        {
            0, 0, 0, 3,
            0, 0, 0, 29,
            10, 10
        };

        const uint8_t invalidCount[] =
        {
            255, 255, 255, 255,
            0, 0, 0, 0,
            0, 0
        };

        check(
            !RequestProcessor::decodeSummary(
                invalidRange,
                sizeof(invalidRange),
                summary),
            "Invalid minimum and maximum accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                invalidSum,
                sizeof(invalidSum),
                summary),
            "Invalid sum accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                invalidEmpty,
                sizeof(invalidEmpty),
                summary),
            "Invalid empty summary accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                invalidSingle,
                sizeof(invalidSingle),
                summary),
            "Invalid single sample summary accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                invalidEqual,
                sizeof(invalidEqual),
                summary),
            "Invalid equal sample summary accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                invalidCount,
                sizeof(invalidCount),
                summary),
            "Oversized sample count accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                invalidRange,
                sizeof(invalidRange) - 1,
                summary),
            "Invalid summary length accepted"
        );

        check(
            !RequestProcessor::decodeSummary(
                nullptr,
                RequestProcessor::RESULT_SIZE,
                summary),
            "Null summary accepted"
        );

        check(
            summary.sampleCount == 100 &&
            summary.sum == 500 &&
            summary.minimum == 1 &&
            summary.maximum == 10,
            "Invalid decoding modified the summary"
        );

        std::cout
            << "[PASS] Invalid processing summary test\n";
    }

    void testResultSerialization()
    {
        const uint8_t data[] =
        {
            5, 10, 15, 20
        };

        AssignPayload assignment =
            makeAssignment(
                data,
                sizeof(data)
            );

        assignment.lbRequestId = 500;
        assignment.attemptId = 3;

        uint8_t output[
            RequestProcessor::RESULT_SIZE
        ] = {};

            ResultPayload result;

            check(
                RequestProcessor::processAssignment(
                    assignment,
                    output,
                    sizeof(output),
                    result),
                "Request processing failed"
            );

            uint8_t encoded[
                Constants::RESULT_FIXED_SIZE +
                    RequestProcessor::RESULT_SIZE
            ] = {};

                std::size_t bytesWritten = 0;

                check(
                    PayloadCodec::serializeResult(
                        result,
                        encoded,
                        sizeof(encoded),
                        bytesWritten),
                    "RESULT serialization failed"
                );

                check(
                    bytesWritten == sizeof(encoded),
                    "Incorrect serialized RESULT size"
                );

                ResultPayload decoded;

                check(
                    PayloadCodec::deserializeResult(
                        encoded,
                        bytesWritten,
                        decoded),
                    "RESULT deserialization failed"
                );

                check(
                    decoded.lbRequestId == 500 &&
                    decoded.attemptId == 3 &&

                    decoded.resultSize ==
                    RequestProcessor::RESULT_SIZE,
                    "Incorrect decoded RESULT metadata"
                );

                ProcessingSummary summary;

                check(
                    RequestProcessor::decodeSummary(
                        decoded.result,
                        decoded.resultSize,
                        summary),
                    "Serialized summary decoding failed"
                );

                check(
                    summary.sampleCount == 4 &&
                    summary.sum == 50 &&
                    summary.minimum == 5 &&
                    summary.maximum == 20,
                    "Incorrect serialized processing result"
                );

                std::cout
                    << "       RESULT payload bytes: "
                    << bytesWritten << "\n";

                std::cout
                    << "[PASS] Processed RESULT serialization test\n";
    }
}

// Runs all request processing tests.
void runRequestProcessorTests()
{
    testBasicProcessing();

    testAllPriorities();

    testEmptyData();

    testMaximumData();

    testRepeatedAssignment();

    testInvalidAssignment();

    testInvalidSummary();

    testResultSerialization();

    std::cout
        << "All request processor tests passed.\n";
}