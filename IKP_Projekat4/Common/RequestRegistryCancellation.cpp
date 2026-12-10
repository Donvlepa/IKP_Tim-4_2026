#include "pch.h"

#include "RequestRegistry.h"

namespace
{
    // Protects request cancellation and queue transitions.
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

// Cancels all unfinished requests after processing threads stop.
int RequestRegistry::cancelUnfinishedRequests(
    RequestCancellationResult& result
) noexcept
{
    result = RequestCancellationResult{};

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

    // An active reservation belongs to the dispatcher.
    // The coordinator must stop TD before cancellation.
    if (reservedRequestId_ != 0)
    {
        return WSAEALREADY;
    }

    // Validate the complete registry before changing state.
    // CRITICAL_SECTION permits recursive acquisition
    // by the current thread.
    RequestDrainSnapshot before;

    const int snapshotError =
        getDrainSnapshot(before);

    if (snapshotError != 0)
    {
        return snapshotError;
    }

    // Cancels one request while the registry lock is held.
    //
    // A non-null source queue identifies a QUEUED request.
    // A null source queue identifies an IN_PROGRESS request.
    const auto cancelOne =
        [&](StoredRequest& stored,
            Queue<uint64_t>* sourceQueue) noexcept -> int
        {
            RequestEntry& entry = stored.entry;

            const bool queued = sourceQueue != nullptr;

            const RequestStatus expectedStatus =
                queued
                ? RequestStatus::QUEUED
                : RequestStatus::IN_PROGRESS;

            if (entry.lbRequestId == 0 ||
                entry.status != expectedStatus ||
                entry.responseSent ||
                stored.responseHandled ||
                stored.resultData != nullptr ||
                stored.resultSize != 0)
            {
                fatalError_ = ERROR_INVALID_DATA;

                return fatalError_;
            }

            // STEP 2: Consume the signal of a queued request.
            if (queued)
            {
                const DWORD waitResult =
                    WaitForSingleObject(
                        semRequests_,
                        0
                    );

                if (waitResult != WAIT_OBJECT_0)
                {
                    fatalError_ =
                        waitResult == WAIT_FAILED
                        ? static_cast<int>(GetLastError())
                        : ERROR_INVALID_DATA;

                    return fatalError_;
                }
            }

            // STEP 3: Prepare the cancellation response.
            //
            // Allocate the response queue node before
            // modifying the request state.
            if (!responseQueue_.enqueue(
                entry.lbRequestId))
            {
                // Restore the original request signal.
                // The request itself remains unchanged.
                if (queued)
                {
                    const int restoreError =
                        restoreRequestSignalLocked();

                    if (restoreError != 0)
                    {
                        return restoreError;
                    }
                }

                return WSAENOBUFS;
            }

            // STEP 4: Remove the original queued request.
            if (queued)
            {
                uint64_t removedId = 0;

                if (!sourceQueue->dequeue(removedId) ||
                    removedId != entry.lbRequestId)
                {
                    fatalError_ = ERROR_INVALID_DATA;

                    return fatalError_;
                }
            }

            // STEP 5: Commit terminal cancellation.
            //
            // Preserve request identity, attempt ID,
            // original payload and user session.
            entry.status = RequestStatus::CANCELLED;

            entry.assignedWorkerId = 0;

            entry.responseSent = false;

            stored.responseHandled = false;

            if (queued)
            {
                ++result.cancelledQueued;
            }
            else
            {
                ++result.cancelledInProgress;
            }

            // STEP 6: Publish the cancellation response.
            if (!ReleaseSemaphore(
                semResponses_,
                1,
                nullptr))
            {
                fatalError_ =
                    static_cast<int>(GetLastError());

                return fatalError_;
            }

            return 0;
        };

    // Cancels all requests in one priority queue.
    const auto cancelQueue =
        [&](Queue<uint64_t>& queue,
            Priority priority) noexcept -> int
        {
            uint64_t requestId = 0;

            while (queue.peek(requestId))
            {
                StoredRequest** found =
                    registry_.find(requestId);

                if (found == nullptr ||
                    *found == nullptr ||
                    (*found)->entry.lbRequestId != requestId ||
                    (*found)->entry.priority != priority ||
                    (*found)->entry.status != RequestStatus::QUEUED ||
                    (*found)->entry.assignedWorkerId != 0)
                {
                    fatalError_ = ERROR_INVALID_DATA;

                    return fatalError_;
                }

                const int error =
                    cancelOne(**found, &queue);

                if (error != 0)
                {
                    return error;
                }
            }

            return 0;
        };

    // STEP 7: Cancel queued requests in priority order.
    int error = cancelQueue(qh_, Priority::HIGH);

    if (error != 0)
    {
        return error;
    }

    error = cancelQueue(qm_, Priority::MEDIUM);

    if (error != 0)
    {
        return error;
    }

    error = cancelQueue(ql_, Priority::LOW);

    if (error != 0)
    {
        return error;
    }

    // STEP 8: Cancel unfinished assigned requests.
    //
    // Do not change COMPLETED or previously CANCELLED requests.
    registry_.forEach(
        [&](uint64_t, StoredRequest*& stored)
        {
            if (error != 0)
            {
                return;
            }

            if (stored == nullptr)
            {
                fatalError_ = ERROR_INVALID_DATA;

                error = fatalError_;

                return;
            }

            if (stored->entry.status ==
                RequestStatus::IN_PROGRESS)
            {
                error = cancelOne(*stored, nullptr);
            }
        }
    );

    if (error != 0)
    {
        return error;
    }

    // STEP 9: Verify that no processing work remains.
    RequestDrainSnapshot after;

    error = getDrainSnapshot(after);

    if (error != 0)
    {
        return error;
    }

    if (!after.isProcessingComplete() ||

        result.cancelledQueued != before.queuedRequests ||

        result.cancelledInProgress !=
        before.inProgressRequests ||

        after.completedRequests !=
        before.completedRequests ||

        after.cancelledRequests !=
        before.cancelledRequests +
        result.getTotalCancelled() ||

        after.totalRequests != before.totalRequests)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    return 0;
}