#include "pch.h"

#include <new>
#include <cstring>

#include "RequestRegistry.h"
#include "Constants.h"

namespace
{
    // Automatically releases the registry critical section.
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

        RegistryLockGuard(
            const RegistryLockGuard&
        ) = delete;

        RegistryLockGuard& operator=(
            const RegistryLockGuard&
            ) = delete;

    private:
        CRITICAL_SECTION& lock_;
    };
}

// Atomically completes an assignment and queues its response.
int RequestRegistry::completeAssignment(
    uint64_t workerId,
    const ResultPayload& result
) noexcept
{
    // STEP 1: Validate result parameters.
    if (workerId == 0 ||
        result.lbRequestId == 0 ||
        result.attemptId == 0 ||
        result.resultSize >
        Constants::MAX_RESULT_DATA_SIZE ||
        (result.resultSize > 0 &&
            result.result == nullptr))
    {
        return WSAEINVAL;
    }

    RegistryLockGuard guard(lock_);

    // STEP 2: Validate registry health.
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

    // STEP 3: Find the corresponding request.
    StoredRequest** found =
        registry_.find(
            result.lbRequestId
        );

    if (found == nullptr ||
        *found == nullptr)
    {
        return WSAEINVAL;
    }

    StoredRequest& stored =
        **found;

    RequestEntry& entry =
        stored.entry;

    // STEP 4: Reject stale or duplicate results.
    if (entry.lbRequestId != result.lbRequestId ||
        entry.status != RequestStatus::IN_PROGRESS ||
        entry.assignedWorkerId != workerId ||
        entry.attemptId != result.attemptId ||
        entry.responseSent)
    {
        return WSAEINVAL;
    }

    if (stored.resultData != nullptr ||
        stored.resultSize != 0)
    {
        fatalError_ = ERROR_INVALID_DATA;

        return fatalError_;
    }

    // STEP 5: Allocate an independent result buffer.
    uint8_t* ownedResult = nullptr;

    if (result.resultSize > 0)
    {
        ownedResult =
            new (std::nothrow)
            uint8_t[result.resultSize];

        if (ownedResult == nullptr)
        {
            return WSAENOBUFS;
        }

        std::memcpy(
            ownedResult,
            result.result,
            result.resultSize
        );
    }

    // STEP 6: Queue the completed request identifier.
    // Preserve the active assignment on allocation failure.
    if (!responseQueue_.enqueue(
        result.lbRequestId))
    {
        delete[] ownedResult;

        return WSAENOBUFS;
    }

    // STEP 7: Store the completed result.
    stored.resultData =
        ownedResult;

    stored.resultSize =
        result.resultSize;

    entry.status =
        RequestStatus::COMPLETED;

    // responseSent remains false.
    // Disconnected users are handled by the output subsystem.

    // STEP 8: Notify the output subsystem.
    if (!ReleaseSemaphore(
        semResponses_,
        1,
        nullptr))
    {
        // Keep the committed result for controlled shutdown.
        fatalError_ =
            static_cast<int>(GetLastError());

        return fatalError_;
    }

    return 0;
}

// Copies a completed result into caller-owned memory.
bool RequestRegistry::copyResultData(
    uint64_t lbRequestId,
    uint8_t* output,
    std::size_t capacity,
    uint32_t& bytesCopied
) noexcept
{
    bytesCopied = 0;

    RegistryLockGuard guard(lock_);

    // STEP 1: Find the request.
    StoredRequest** found =
        registry_.find(lbRequestId);

    if (found == nullptr ||
        *found == nullptr)
    {
        return false;
    }

    const StoredRequest& stored =
        **found;

    const RequestEntry& entry =
        stored.entry;

    // STEP 2: Require a completed request.
    if (entry.status !=
        RequestStatus::COMPLETED)
    {
        return false;
    }

    // STEP 3: Validate output capacity.
    if (capacity < stored.resultSize ||
        (stored.resultSize > 0 &&
            output == nullptr))
    {
        return false;
    }

    // STEP 4: Copy the owned result.
    if (stored.resultSize > 0)
    {
        if (stored.resultData == nullptr)
        {
            return false;
        }

        std::memcpy(
            output,
            stored.resultData,
            stored.resultSize
        );
    }

    bytesCopied =
        stored.resultSize;

    return true;
}