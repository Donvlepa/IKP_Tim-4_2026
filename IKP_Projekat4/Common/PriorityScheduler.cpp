
#include "pch.h"
#include "PriorityScheduler.h"
#include "Constants.h"

PriorityScheduler::PriorityScheduler() noexcept
    : highCount_(0), mediumCount_(0)
{
}

bool PriorityScheduler::selectPriority(
    const PriorityQueueState& queues,
    Priority& priority) const noexcept
{
    if (queues.hasHigh &&
        (highCount_ < Constants::PRIORITY_RATIO ||
            (!queues.hasMedium && !queues.hasLow)))
    {
        priority = Priority::HIGH;
        return true;
    }

    if (queues.hasMedium &&
        (mediumCount_ < Constants::PRIORITY_RATIO ||
            !queues.hasLow))
    {
        priority = Priority::MEDIUM;
        return true;
    }

    if (queues.hasLow)
    {
        priority = Priority::LOW;
        return true;
    }

    return false;
}

bool PriorityScheduler::commitAssignment(
    const PriorityQueueState& before,
    Priority priority,
    const PriorityQueueState& after) noexcept
{
    Priority expected = Priority::HIGH;

    if (!selectPriority(before, expected) ||
        expected != priority)
    {
        return false;
    }

    // Reset counters when no lower-priority request is waiting.
    if (!before.hasMedium && !before.hasLow)
    {
        highCount_ = 0;
    }

    if (!before.hasLow)
    {
        mediumCount_ = 0;
    }

    switch (priority)
    {
    case Priority::HIGH:
        if (before.hasMedium || before.hasLow)
        {
            ++highCount_;
        }
        break;

    case Priority::MEDIUM:
        highCount_ = 0;

        if (before.hasLow)
        {
            ++mediumCount_;
        }
        break;

    case Priority::LOW:
        highCount_ = 0;
        mediumCount_ = 0;
        break;
    }

    // Preserve scheduling credit while lower queues are waiting.
    if (!after.hasMedium && !after.hasLow)
    {
        highCount_ = 0;
    }

    if (!after.hasLow)
    {
        mediumCount_ = 0;
    }

    return true;
}

uint32_t PriorityScheduler::getHighCount() const noexcept
{
    return highCount_;
}

uint32_t PriorityScheduler::getMediumCount() const noexcept
{
    return mediumCount_;
}

void PriorityScheduler::reset() noexcept
{
    highCount_ = 0;
    mediumCount_ = 0;
}
