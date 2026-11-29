
#pragma once

#include <cstdint>
#include "Enums.h"

// Describes which priority queues contain requests.
struct PriorityQueueState
{
    bool hasHigh;
    bool hasMedium;
    bool hasLow;
};

// Implements hierarchical 5:1 priority scheduling.
// Owned and used by a single dispatcher thread.
class PriorityScheduler
{
public:
    PriorityScheduler() noexcept;

    // Selects a priority without changing counters.
    // Leaves priority unchanged when all queues are empty.
    bool selectPriority(
        const PriorityQueueState& queues,
        Priority& priority) const noexcept;

    // Commits one successful assignment using queue snapshots
    // taken immediately before and after removing the request.
    // Preserves credit while a lower-priority queue is waiting.
    // Returns false for an inconsistent selected priority.
    bool commitAssignment(
        const PriorityQueueState& before,
        Priority priority,
        const PriorityQueueState& after) noexcept;

    // Returns the current HIGH scheduling counter.
    uint32_t getHighCount() const noexcept;

    // Returns the current MEDIUM scheduling counter.
    uint32_t getMediumCount() const noexcept;

    // Resets both scheduling counters.
    void reset() noexcept;

private:
    uint32_t highCount_;
    uint32_t mediumCount_;
};
