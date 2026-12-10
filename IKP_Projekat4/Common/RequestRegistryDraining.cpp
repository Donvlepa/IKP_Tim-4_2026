#include "pch.h"

#include "RequestRegistry.h"

namespace
{
    // Protects a consistent registry snapshot.
    class RegistryLockGuard
    {
    public:
        explicit RegistryLockGuard(
            CRITICAL_SECTION& lock
        ) noexcept
            : lock_(lock)
        {
            EnterCriticalSection(&lock_);
        }

        ~RegistryLockGuard() noexcept
        {
            LeaveCriticalSection(&lock_);
        }

        RegistryLockGuard(const RegistryLockGuard&) = delete;
        RegistryLockGuard& operator=(
            const RegistryLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };
}

// Collects a consistent snapshot of all outstanding work.
int RequestRegistry::getDrainSnapshot(
    RequestDrainSnapshot& snapshot
) noexcept
{
    snapshot = RequestDrainSnapshot{};

    RegistryLockGuard guard(lock_);

    // STEP 1: Validate registry health.
    if (fatalError_ != 0)
    {
        return fatalError_;
    }

    if (!registry_.isValid() ||
        semRequests_ == nullptr ||
        semResponses_ == nullptr)
    {
        return WSAEINVAL;
    }

    RequestDrainSnapshot current;

    // STEP 2: Capture physical queue and operation states.
    current.totalRequests = registry_.size();

    current.queuedHighRequests = qh_.size();
    current.queuedMediumRequests = qm_.size();
    current.queuedLowRequests = ql_.size();

    current.queuedResponses = responseQueue_.size();

    current.reservedRequestId = reservedRequestId_;
    current.activeResponseId = activeResponseId_;

    current.activeResponses =
        activeResponseId_ == 0 ? 0 : 1;

    std::size_t queuedHigh = 0;
    std::size_t queuedMedium = 0;
    std::size_t queuedLow = 0;

    std::size_t pendingResponses = 0;

    bool reservedFound = reservedRequestId_ == 0;
    bool activeFound = activeResponseId_ == 0;

    bool consistent = true;

    // STEP 3: Inspect every stored request under the same lock.
    registry_.forEach(
        [&](uint64_t id, StoredRequest*& stored)
        {
            if (stored == nullptr ||
                stored->entry.lbRequestId != id ||
                stored->userSessionId == 0)
            {
                consistent = false;

                return;
            }

            const RequestEntry& entry = stored->entry;

            bool terminal = false;

            switch (entry.status)
            {
            case RequestStatus::QUEUED:

                ++current.queuedRequests;

                if (entry.assignedWorkerId != 0)
                {
                    consistent = false;
                }

                switch (entry.priority)
                {
                case Priority::HIGH:
                    ++queuedHigh;
                    break;

                case Priority::MEDIUM:
                    ++queuedMedium;
                    break;

                case Priority::LOW:
                    ++queuedLow;
                    break;

                default:
                    consistent = false;
                    break;
                }

                if (id == reservedRequestId_)
                {
                    reservedFound = true;
                }

                break;

            case RequestStatus::IN_PROGRESS:

                ++current.inProgressRequests;

                if (entry.assignedWorkerId == 0 ||
                    entry.attemptId == 0)
                {
                    consistent = false;
                }

                break;

            case RequestStatus::COMPLETED:

                ++current.completedRequests;

                terminal = true;

                break;

            case RequestStatus::CANCELLED:

                ++current.cancelledRequests;

                terminal = true;

                break;

            default:

                consistent = false;

                return;
            }

            // STEP 4: Classify response delivery state.
            if (!terminal)
            {
                if (entry.responseSent ||
                    stored->responseHandled ||
                    id == activeResponseId_)
                {
                    consistent = false;
                }

                return;
            }

            if (entry.responseSent &&
                !stored->responseHandled)
            {
                consistent = false;
            }

            if (stored->responseHandled)
            {
                if (entry.responseSent)
                {
                    ++current.sentResponses;
                }
                else
                {
                    ++current.undeliveredResponses;

                    if (entry.userConnected)
                    {
                        consistent = false;
                    }
                }

                if (id == activeResponseId_)
                {
                    consistent = false;
                }
            }
            else
            {
                ++pendingResponses;

                if (id == activeResponseId_)
                {
                    activeFound = true;
                }
            }
        }
    );

    // STEP 5: Verify registry, queue and delivery invariants.
    const std::size_t classifiedRequests =
        current.queuedRequests +
        current.inProgressRequests +
        current.completedRequests +
        current.cancelledRequests;

    const std::size_t terminalRequests =
        current.completedRequests +
        current.cancelledRequests;

    if (!consistent ||
        !reservedFound ||
        !activeFound ||

        classifiedRequests != current.totalRequests ||

        queuedHigh != current.queuedHighRequests ||
        queuedMedium != current.queuedMediumRequests ||
        queuedLow != current.queuedLowRequests ||

        pendingResponses !=
        current.getPendingResponseCount() ||

        terminalRequests !=
        current.sentResponses +
        current.undeliveredResponses +
        pendingResponses)
    {
        return ERROR_INVALID_DATA;
    }

    // STEP 6: Publish a complete valid snapshot.
    current.valid = true;

    snapshot = current;

    return 0;
}