#pragma once

#include <cstdint>
#include <cstddef>

#include "Payloads.h"
#include "RequestProcessor.h"

namespace StressWorkload
{
    constexpr std::size_t MAX_REQUESTS = 10000;
    constexpr std::size_t SMOKE_REQUESTS = 100;
    constexpr std::size_t WORKER_COUNT = 5;
    constexpr std::size_t DATA_SIZE = 5;

    // Contains request or response counts by priority.
    struct PriorityCounts
    {
        std::size_t high = 0;
        std::size_t medium = 0;
        std::size_t low = 0;

        void add(Priority priority) noexcept
        {
            switch (priority)
            {
            case Priority::HIGH:
                ++high;
                break;

            case Priority::MEDIUM:
                ++medium;
                break;

            case Priority::LOW:
                ++low;
                break;
            }
        }

        std::size_t total() const noexcept
        {
            return high + medium + low;
        }
    };

    // Generates an interleaved 50/30/20 priority distribution.
    // The request identifier must be positive.
    inline Priority getPriority(uint64_t requestId) noexcept
    {
        static const Priority distribution[10] =
        {
            Priority::HIGH,
            Priority::MEDIUM,
            Priority::LOW,
            Priority::HIGH,
            Priority::MEDIUM,
            Priority::HIGH,
            Priority::LOW,
            Priority::HIGH,
            Priority::MEDIUM,
            Priority::HIGH
        };

        return distribution[(requestId - 1) % 10];
    }

    // Generates deterministic data for a unique request.
    inline bool makeRequest(
        uint64_t requestId,
        uint8_t(&data)[DATA_SIZE],
        RequestPayload& request
    ) noexcept
    {
        if (requestId == 0 || requestId > MAX_REQUESTS)
        {
            return false;
        }

        const uint8_t base =
            static_cast<uint8_t>((requestId - 1) % 200);

        for (std::size_t i = 0; i < DATA_SIZE; ++i)
        {
            data[i] = static_cast<uint8_t>(base + i + 1);
        }

        request.clientRequestId = requestId;
        request.priority = getPriority(requestId);
        request.dataSize = static_cast<uint32_t>(DATA_SIZE);
        request.data = data;

        return true;
    }

    // Calculates the expected processing result independently.
    inline ProcessingSummary getExpectedSummary(
        uint64_t requestId
    ) noexcept
    {
        const uint32_t base =
            static_cast<uint32_t>((requestId - 1) % 200);

        ProcessingSummary summary;

        summary.sampleCount = 5;
        summary.sum = 5 * base + 15;
        summary.minimum = static_cast<uint8_t>(base + 1);
        summary.maximum = static_cast<uint8_t>(base + 5);

        return summary;
    }

    enum class ValidationStatus
    {
        Accepted,
        Duplicate,
        Invalid
    };

    // Validates responses independently of their arrival order.
    // All storage is fixed-size and owned by the tracker.
    class ResponseTracker
    {
    public:
        explicit ResponseTracker(std::size_t expectedCount) noexcept
            : expectedCount_(expectedCount)
        {
        }

        ResponseTracker(const ResponseTracker&) = delete;
        ResponseTracker& operator=(const ResponseTracker&) = delete;

        bool isValid() const noexcept
        {
            return expectedCount_ > 0 &&
                expectedCount_ <= MAX_REQUESTS;
        }

        // Validates request identity, uniqueness and result data.
        ValidationStatus accept(const ResponsePayload& response) noexcept
        {
            const uint64_t id = response.clientRequestId;

            if (!isValid() || id == 0 || id > expectedCount_)
            {
                ++invalid_;
                return ValidationStatus::Invalid;
            }

            if (seen_[static_cast<std::size_t>(id)])
            {
                ++duplicates_;
                return ValidationStatus::Duplicate;
            }

            if (response.status != ResponseStatus::SUCCESS)
            {
                ++invalid_;
                return ValidationStatus::Invalid;
            }

            ProcessingSummary actual;

            if (!RequestProcessor::decodeSummary(
                response.result, response.resultSize, actual))
            {
                ++invalid_;
                return ValidationStatus::Invalid;
            }

            const ProcessingSummary expected = getExpectedSummary(id);

            if (actual.sampleCount != expected.sampleCount ||
                actual.sum != expected.sum ||
                actual.minimum != expected.minimum ||
                actual.maximum != expected.maximum)
            {
                ++invalid_;
                return ValidationStatus::Invalid;
            }

            seen_[static_cast<std::size_t>(id)] = true;

            counts_.add(getPriority(id));

            return ValidationStatus::Accepted;
        }

        const PriorityCounts& getCounts() const noexcept
        {
            return counts_;
        }

        std::size_t getMissingCount() const noexcept
        {
            return isValid() ? expectedCount_ - counts_.total() : 0;
        }

        std::size_t getDuplicateCount() const noexcept
        {
            return duplicates_;
        }

        std::size_t getInvalidCount() const noexcept
        {
            return invalid_;
        }

        bool isComplete() const noexcept
        {
            return isValid() &&
                getMissingCount() == 0 &&
                duplicates_ == 0 &&
                invalid_ == 0;
        }

    private:
        std::size_t expectedCount_;

        bool seen_[MAX_REQUESTS + 1] = {};

        PriorityCounts counts_;

        std::size_t duplicates_ = 0;
        std::size_t invalid_ = 0;
    };
}