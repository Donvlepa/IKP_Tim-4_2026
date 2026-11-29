
#include <iostream>
#include <cstdlib>

#include "PriorityScheduler.h"
#include "TestSuites.h"

namespace
{
    constexpr PriorityQueueState ALL{ true, true, true };
    constexpr PriorityQueueState EMPTY{ false, false, false };

    // Checks a test condition.
    void check(bool condition, const char* message)
    {
        if (!condition)
        {
            std::cerr << "[FAIL] " << message << "\n";
            std::abort();
        }
    }

    // Verifies the selected priority.
    void expectSelection(
        const PriorityScheduler& scheduler,
        const PriorityQueueState& queues,
        Priority expected)
    {
        Priority selected = Priority::LOW;

        check(
            scheduler.selectPriority(queues, selected),
            "No priority selected"
        );

        check(
            selected == expected,
            "Incorrect priority selected"
        );
    }

    // Simulates one successful assignment.
    void assign(
        PriorityScheduler& scheduler,
        const PriorityQueueState& before,
        Priority expected,
        const PriorityQueueState& after)
    {
        expectSelection(scheduler, before, expected);

        check(
            scheduler.commitAssignment(
                before, expected, after),
            "Assignment commit failed"
        );
    }

    // Verifies both scheduling counters.
    void expectCounts(
        const PriorityScheduler& scheduler,
        uint32_t high,
        uint32_t medium)
    {
        check(
            scheduler.getHighCount() == high,
            "Incorrect high counter"
        );

        check(
            scheduler.getMediumCount() == medium,
            "Incorrect medium counter"
        );
    }

    // Tests selection from empty queues.
    void testEmpty()
    {
        PriorityScheduler scheduler;

        Priority selected = Priority::MEDIUM;

        expectCounts(scheduler, 0, 0);

        check(
            !scheduler.selectPriority(EMPTY, selected),
            "Selected from empty queues"
        );

        check(
            selected == Priority::MEDIUM,
            "Empty selection changed output"
        );

        check(
            !scheduler.commitAssignment(
                EMPTY, selected, EMPTY),
            "Committed empty assignment"
        );

        expectCounts(scheduler, 0, 0);

        std::cout
            << "[PASS] Empty priority queues test\n";
    }

    // Tests scheduling with only one available priority.
    void testSingle(
        const PriorityQueueState& queues,
        Priority expected,
        const char* name)
    {
        PriorityScheduler scheduler;

        for (int i = 0; i < 20; ++i)
        {
            assign(
                scheduler, queues, expected, queues
            );

            expectCounts(scheduler, 0, 0);
        }

        std::cout << "[PASS] " << name << "\n";
    }

    // Tests the 5:1 ratio between two priorities.
    void testPair(
        const PriorityQueueState& queues,
        Priority higher,
        Priority lower,
        const char* name)
    {
        PriorityScheduler scheduler;

        for (int cycle = 0; cycle < 10; ++cycle)
        {
            for (int i = 0; i < 5; ++i)
            {
                assign(
                    scheduler, queues, higher, queues
                );

                if (higher == Priority::HIGH)
                {
                    expectCounts(scheduler, i + 1, 0);
                }
                else
                {
                    expectCounts(scheduler, 0, i + 1);
                }
            }

            assign(
                scheduler, queues, lower, queues
            );

            expectCounts(scheduler, 0, 0);
        }

        std::cout << "[PASS] " << name << "\n";
    }

    // Tests a complete hierarchical scheduling cycle.
    void testAllPriorities()
    {
        PriorityScheduler scheduler;

        for (int block = 0; block < 6; ++block)
        {
            for (int i = 0; i < 5; ++i)
            {
                assign(
                    scheduler,
                    ALL,
                    Priority::HIGH,
                    ALL
                );

                expectCounts(
                    scheduler, i + 1, block
                );
            }

            assign(
                scheduler,
                ALL,
                block < 5
                ? Priority::MEDIUM
                : Priority::LOW,
                ALL
            );

            expectCounts(
                scheduler,
                0,
                block < 5 ? block + 1 : 0
            );
        }

        std::cout
            << "[PASS] Hierarchical 5:1 cycle test\n";
    }

    // Tests draining and refilling priority queues.
    void testDrainAndRefill()
    {
        const PriorityQueueState noHigh{
            false, true, true
        };

        const PriorityQueueState noMedium{
            true, false, true
        };

        const PriorityQueueState noLow{
            true, true, false
        };

        const PriorityQueueState onlyHigh{
            true, false, false
        };

        PriorityScheduler scheduler;

        // Drain and refill the HIGH queue.
        for (int i = 0; i < 4; ++i)
        {
            assign(
                scheduler, ALL, Priority::HIGH, ALL
            );
        }

        assign(
            scheduler, ALL, Priority::HIGH, noHigh
        );

        expectCounts(scheduler, 5, 0);

        assign(
            scheduler, ALL, Priority::MEDIUM, ALL
        );

        expectCounts(scheduler, 0, 1);

        // Skip an empty HIGH queue.
        assign(
            scheduler,
            noHigh,
            Priority::MEDIUM,
            noHigh
        );

        expectCounts(scheduler, 0, 2);

        scheduler.reset();

        // Drain and refill the MEDIUM queue.
        for (int i = 0; i < 5; ++i)
        {
            assign(
                scheduler, ALL, Priority::HIGH, ALL
            );
        }

        assign(
            scheduler, ALL, Priority::MEDIUM, noMedium
        );

        expectCounts(scheduler, 0, 1);

        assign(
            scheduler,
            noMedium,
            Priority::HIGH,
            noMedium
        );

        assign(
            scheduler, ALL, Priority::HIGH, ALL
        );

        expectCounts(scheduler, 2, 1);

        for (int i = 0; i < 3; ++i)
        {
            assign(
                scheduler,
                noMedium,
                Priority::HIGH,
                noMedium
            );
        }

        assign(
            scheduler,
            noMedium,
            Priority::LOW,
            noMedium
        );

        expectCounts(scheduler, 0, 0);

        scheduler.reset();

        // Drain and refill the LOW queue.
        for (int block = 0; block < 5; ++block)
        {
            for (int i = 0; i < 5; ++i)
            {
                assign(
                    scheduler,
                    ALL,
                    Priority::HIGH,
                    ALL
                );
            }

            assign(
                scheduler,
                ALL,
                Priority::MEDIUM,
                ALL
            );
        }

        for (int i = 0; i < 5; ++i)
        {
            assign(
                scheduler, ALL, Priority::HIGH, ALL
            );
        }

        assign(
            scheduler, ALL, Priority::LOW, noLow
        );

        expectCounts(scheduler, 0, 0);

        assign(
            scheduler, ALL, Priority::HIGH, ALL
        );

        expectCounts(scheduler, 1, 0);

        // No lower-priority request remains.
        assign(
            scheduler,
            onlyHigh,
            Priority::HIGH,
            EMPTY
        );

        expectCounts(scheduler, 0, 0);

        std::cout
            << "[PASS] Queue drain and refill test\n";
    }

    // Tests failed assignments and explicit reset.
    void testFailedAssignmentAndReset()
    {
        PriorityScheduler scheduler;

        for (int i = 0; i < 5; ++i)
        {
            assign(
                scheduler, ALL, Priority::HIGH, ALL
            );
        }

        // Simulate failed assignments without committing.
        for (int i = 0; i < 10; ++i)
        {
            expectSelection(
                scheduler, ALL, Priority::MEDIUM
            );

            expectCounts(scheduler, 5, 0);
        }

        check(
            !scheduler.commitAssignment(
                ALL, Priority::HIGH, ALL),
            "Invalid assignment was committed"
        );

        expectCounts(scheduler, 5, 0);

        assign(
            scheduler, ALL, Priority::MEDIUM, ALL
        );

        expectCounts(scheduler, 0, 1);

        assign(
            scheduler, ALL, Priority::HIGH, ALL
        );

        scheduler.reset();

        expectCounts(scheduler, 0, 0);

        expectSelection(
            scheduler, ALL, Priority::HIGH
        );

        std::cout
            << "[PASS] Failed assignment and reset test\n";
    }

    // Tests starvation protection with intermittent queues.
    void testIntermittentHigherQueues()
    {
        const PriorityQueueState noHigh{
            false, true, true
        };

        const PriorityQueueState noMedium{
            true, false, true
        };

        PriorityScheduler scheduler;

        // Each selected HIGH or MEDIUM request is
        // the last request in its queue.
        // Producers refill it before the next selection.
        for (int block = 0; block < 6; ++block)
        {
            for (int i = 0; i < 5; ++i)
            {
                assign(
                    scheduler,
                    ALL,
                    Priority::HIGH,
                    noHigh
                );
            }

            if (block < 5)
            {
                assign(
                    scheduler,
                    ALL,
                    Priority::MEDIUM,
                    noMedium
                );
            }
            else
            {
                assign(
                    scheduler,
                    ALL,
                    Priority::LOW,
                    ALL
                );
            }
        }

        expectCounts(scheduler, 0, 0);

        std::cout
            << "[PASS] Intermittent higher queues test\n";
    }

    // Tests scheduling distribution under continuous load.
    void testStarvationProtection()
    {
        PriorityScheduler scheduler;

        int high = 0;
        int medium = 0;
        int low = 0;

        int lastLow = 0;

        for (int i = 1; i <= 3600; ++i)
        {
            Priority selected = Priority::HIGH;

            check(
                scheduler.selectPriority(ALL, selected),
                "Selection failed under load"
            );

            check(
                scheduler.commitAssignment(
                    ALL, selected, ALL),
                "Commit failed under load"
            );

            switch (selected)
            {
            case Priority::HIGH:
                ++high;
                break;

            case Priority::MEDIUM:
                ++medium;
                break;

            case Priority::LOW:
                ++low;

                check(
                    i - lastLow == 36,
                    "Incorrect LOW service gap"
                );

                lastLow = i;
                break;
            }
        }

        check(
            high == 3000 &&
            medium == 500 &&
            low == 100,
            "Incorrect scheduling distribution"
        );

        std::cout
            << "       HIGH: " << high
            << " | MEDIUM: " << medium
            << " | LOW: " << low << "\n";

        std::cout
            << "[PASS] Starvation protection test\n";
    }
}

// Runs all priority scheduler tests.
void runPrioritySchedulerTests()
{
    testEmpty();

    testSingle(
        { true, false, false },
        Priority::HIGH,
        "HIGH only test"
    );

    testSingle(
        { false, true, false },
        Priority::MEDIUM,
        "MEDIUM only test"
    );

    testSingle(
        { false, false, true },
        Priority::LOW,
        "LOW only test"
    );

    testPair(
        { true, true, false },
        Priority::HIGH,
        Priority::MEDIUM,
        "HIGH and MEDIUM test"
    );

    testPair(
        { true, false, true },
        Priority::HIGH,
        Priority::LOW,
        "HIGH and LOW test"
    );

    testPair(
        { false, true, true },
        Priority::MEDIUM,
        Priority::LOW,
        "MEDIUM and LOW test"
    );

    testAllPriorities();

    testDrainAndRefill();

    testFailedAssignmentAndReset();

    testIntermittentHigherQueues();

    testStarvationProtection();

    std::cout
        << "All priority scheduler tests passed.\n";
}
