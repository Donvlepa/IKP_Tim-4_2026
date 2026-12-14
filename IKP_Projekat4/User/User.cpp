#include "pch.h"

#include <winsock2.h>

#include <iostream>
#include <cstring>
#include <cstdint>

#include "WinsockContext.h"
#include "TcpClient.h"
#include "MessageIO.h"
#include "Payloads.h"
#include "Constants.h"
#include "UserResponseReceiver.h"

namespace
{
    constexpr const char* SERVER_ADDRESS =
        "127.0.0.1";

    // Converts a command-line argument into a priority.
    bool parsePriority(
        const char* argument,
        Priority& priority
    )
    {
        if (std::strcmp(
            argument,
            "high") == 0)
        {
            priority =
                Priority::HIGH;

            return true;
        }

        if (std::strcmp(
            argument,
            "medium") == 0)
        {
            priority =
                Priority::MEDIUM;

            return true;
        }

        if (std::strcmp(
            argument,
            "low") == 0)
        {
            priority =
                Priority::LOW;

            return true;
        }

        return false;
    }

    // Returns the display name of a priority.
    const char* getPriorityName(
        Priority priority
    )
    {
        switch (priority)
        {
        case Priority::HIGH:

            return "HIGH";

        case Priority::MEDIUM:

            return "MEDIUM";

        case Priority::LOW:

            return "LOW";

        default:

            return "UNKNOWN";
        }
    }

    // Prints the independently decoded processing result.
    void printResponse(
        const ReceivedUserResponse& response
    )
    {
        std::cout
            << "\n================================\n"
            << "          USER RESPONSE          \n"
            << "================================\n"

            << "Client request ID: "
            << response.clientRequestId << "\n"

            << "Status: "
            << (
                response.status ==
                ResponseStatus::SUCCESS

                ? "SUCCESS"
                : "CANCELLED"
                )
            << "\n"

            << "Result data size: "
            << response.resultSize
            << " bytes\n"

            << "Total RESPONSE bytes: "
            << response.bytesReceived
            << "\n";

        if (response.status ==
            ResponseStatus::SUCCESS)
        {
            std::cout
                << "\n[PROCESSING RESULT]\n"

                << "Sample count: "
                << response.summary.sampleCount
                << "\n"

                << "Sum: "
                << response.summary.sum
                << "\n"

                << "Minimum: "
                << static_cast<unsigned int>(
                    response.summary.minimum
                    )
                << "\n"

                << "Maximum: "
                << static_cast<unsigned int>(
                    response.summary.maximum
                    )
                << "\n";
        }

        std::cout
            << "================================\n";
    }

    // Executes the complete user communication cycle.
    int runUser(
        Priority priority
    )
    {
        // STEP 1: Connect to the Load Balancer.
        TcpClient client;

        std::cout
            << "[UR] Connecting to "
            << SERVER_ADDRESS << ":"
            << Constants::SERVER_PORT
            << "...\n";

        int result =
            client.connectTo(
                SERVER_ADDRESS,
                Constants::SERVER_PORT
            );

        if (result != 0)
        {
            std::cerr
                << "[ERROR] Connection failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[UR] Connected to Load Balancer.\n";

        // STEP 2: Register the user connection.
        RegisterUrPayload registration;

        std::size_t bytesSent = 0;

        result =
            MessageIO::sendMessage(
                client.getSocket(),
                registration,
                bytesSent
            );

        if (result != 0)
        {
            std::cerr
                << "[ERROR] User registration sending failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[UR] REGISTER_UR sent successfully.\n"

            << "[UR] Registration bytes: "
            << bytesSent << "\n";

        // STEP 3: Prepare the user request.
        const uint8_t requestData[] =
        {
            10, 20, 30, 40, 50
        };

        RequestPayload request;

        request.clientRequestId = 1;

        request.priority =
            priority;

        request.dataSize =
            static_cast<uint32_t>(
                sizeof(requestData)
                );

        request.data =
            requestData;

        std::cout
            << "\n[UR] Preparing request...\n"

            << "[UR] Client request ID: "
            << request.clientRequestId
            << "\n"

            << "[UR] Priority: "
            << getPriorityName(
                request.priority
            )
            << "\n"

            << "[UR] Data size: "
            << request.dataSize
            << " bytes\n";

        // STEP 4: Send the complete request.
        result =
            MessageIO::sendMessage(
                client.getSocket(),
                request,
                bytesSent
            );

        if (result != 0)
        {
            std::cerr
                << "[ERROR] Request sending failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[UR] REQUEST sent successfully.\n"

            << "[UR] Total request bytes: "
            << bytesSent << "\n";

        // STEP 5: Wait for the corresponding response.
        std::cout
            << "\n[UR] Waiting for RESPONSE...\n"

            << "[UR] Response timeout: "
            << UserResponseReceiver::
            DEFAULT_RESPONSE_TIMEOUT_MS
            << " ms\n";

        UserResponseReceiver receiver(
            client.getSocket()
        );

        ReceivedUserResponse response;

        result =
            receiver.receive(
                request.clientRequestId,
                response
            );

        if (result != 0)
        {
            if (result == WSAETIMEDOUT)
            {
                std::cerr
                    << "[ERROR] Response waiting timed out.\n";
            }
            else if (result == WSAECONNRESET)
            {
                std::cerr
                    << "[ERROR] Load Balancer connection closed.\n";
            }
            else if (result == ERROR_INVALID_DATA)
            {
                std::cerr
                    << "[ERROR] Invalid RESPONSE received.\n";
            }
            else
            {
                std::cerr
                    << "[ERROR] Response reception failed."
                    << " Error: "
                    << result << "\n";
            }

            return 1;
        }

        // STEP 6: Validate the application result
        // against the submitted request metadata.
        if (response.status ==
            ResponseStatus::SUCCESS &&

            response.summary.sampleCount !=
            request.dataSize)
        {
            std::cerr
                << "[ERROR] Result sample count mismatch.\n";

            return 1;
        }

        std::cout
            << "[UR] RESPONSE received successfully.\n";

        // STEP 7: Display the response.
        printResponse(response);

        const bool cancelled =
            response.status ==
            ResponseStatus::CANCELLED;

        if (cancelled)
        {
            std::cout
                << "[UR] Request was cancelled.\n";
        }
        else
        {
            std::cout
                << "[UR] Request completed successfully.\n";
        }

        // STEP 8: Close the user connection.
        result =
            client.disconnect();

        if (result != 0)
        {
            std::cerr
                << "[ERROR] Client cleanup failed."
                << " Error: "
                << result << "\n";

            return 1;
        }

        std::cout
            << "[UR] Disconnected from Load Balancer.\n";

        return cancelled
            ? 2
            : 0;
    }
}

int main(
    int argc,
    char* argv[]
)
{
    std::cout
        << "================================\n"
        << "              USER              \n"
        << "================================\n\n";

    // STEP 1: Select the request priority.
    Priority priority =
        Priority::HIGH;

    if (argc > 2 ||

        (argc == 2 &&
            !parsePriority(
                argv[1],
                priority)))
    {
        std::cerr
            << "Usage: User.exe [high|medium|low]\n";

        return 1;
    }

    // STEP 2: Initialize Winsock.
    WinsockContext winsock;

    int result =
        winsock.initialize();

    if (result != 0)
    {
        std::cerr
            << "[ERROR] Winsock initialization failed."
            << " Error: "
            << result << "\n";

        return 1;
    }

    std::cout
        << "[UR] Winsock initialized successfully.\n";

    // STEP 3: Execute the complete user lifecycle.
    // The TCP client is destroyed before Winsock cleanup.
    int exitCode =
        runUser(priority);

    // STEP 4: Release Winsock resources.
    result =
        winsock.cleanup();

    if (result != 0)
    {
        std::cerr
            << "[ERROR] Winsock cleanup failed."
            << " Error: "
            << result << "\n";

        exitCode = 1;
    }
    else
    {
        std::cout
            << "[UR] Winsock resources released.\n";
    }

    if (exitCode == 0)
    {
        std::cout
            << "[UR] User stopped successfully.\n";
    }
    else if (exitCode == 2)
    {
        std::cout
            << "[UR] User stopped after request cancellation.\n";
    }
    else
    {
        std::cerr
            << "[UR] User stopped with an error.\n";
    }

    return exitCode;
}