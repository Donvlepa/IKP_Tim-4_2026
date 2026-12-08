#pragma once

#include <winsock2.h>
#include <Windows.h>
#include <cstdint>

#include "RequestRegistry.h"

// Contains synchronized output thread statistics.
struct ResponseThreadStatistics
{
    bool running = false;

    uint64_t sentResponses = 0;
    uint64_t skippedResponses = 0;
    uint64_t failedResponses = 0;

    uint64_t idleCycles = 0;
    uint64_t totalBytesSent = 0;

    int lastTransportError = 0;
    int lastError = 0;

    ResponseDeliveryResult lastResult;
};

// Owns the Load Balancer output thread.
// The request registry must outlive this object.
// Only one output thread may consume the response queue.
class ResponseThread
{
public:
    explicit ResponseThread(
        RequestRegistry& requests
    ) noexcept;

    ~ResponseThread() noexcept;

    ResponseThread(
        const ResponseThread&
    ) = delete;

    ResponseThread& operator=(
        const ResponseThread&
        ) = delete;

    ResponseThread(
        ResponseThread&&
    ) = delete;

    ResponseThread& operator=(
        ResponseThread&&
        ) = delete;

    // Starts the output thread.
    int start(
        uint32_t sendTimeoutMs = 2000
    ) noexcept;

    // Requests shutdown and joins the output thread.
    int stop() noexcept;

    // Returns synchronized statistics.
    ResponseThreadStatistics getStatistics()
        noexcept;

private:
    RequestRegistry& requests_;

    HANDLE stopEvent_ = nullptr;
    HANDLE thread_ = nullptr;

    uint32_t sendTimeoutMs_ = 2000;

    ResponseThreadStatistics workingStatistics_;
    ResponseThreadStatistics publishedStatistics_;

    CRITICAL_SECTION statisticsLock_;

    static unsigned __stdcall threadEntry(
        void* parameter
    );

    // Executes the output thread loop.
    unsigned run() noexcept;

    // Publishes a consistent statistics snapshot.
    void publishStatistics() noexcept;
};