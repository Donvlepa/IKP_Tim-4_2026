#include <iostream>
#include <cstring>
#include "TestSuites.h"

namespace
{
    void runSuite(const char* name, void (*test)())
    {
        std::cout << "\n[" << name << "]\n";
        test();
    }
}

int main(int argc, char* argv[])
{
    // Special test execution modes.
    if (argc == 2)
    {
        // UMDH memory leak testing mode.
        if (std::strcmp(argv[1], "umdh") == 0)
        {
            std::cout << "\n[UMDH WARMUP]\n";

            runStressInfrastructureTests();
            runWorkerFailureStressTests();

            std::cout << "\n[UMDH BASELINE READY]\n";
            std::cout << "Press ENTER after snapshot 1."
                << std::endl;

            std::cin.get();

            for (int batch = 1; batch <= 2; ++batch)
            {
                for (int i = 0; i < 10; ++i)
                {
                    std::cout << "\n[UMDH BATCH "
                        << batch << " - RUN "
                        << i + 1 << "/10]\n";

                    runStressInfrastructureTests();
                    runWorkerFailureStressTests();
                }

                std::cout << "\n[UMDH SNAPSHOT "
                    << batch + 1 << " READY]\n";

                std::cout << "Press ENTER after snapshot."
                    << std::endl;

                std::cin.get();
            }

            std::cout << "\nUMDH TEST COMPLETED.\n";

            return 0;
        }

        // Repeated stress test without worker failure.
        if (std::strcmp(argv[1], "stress1") == 0)
        {
            for (int i = 0; i < 30; ++i)
            {
                std::cout << "\nSTRESS TEST 1 - RUN "
                    << i + 1 << "/30\n";

                runStressInfrastructureTests();
            }

            return 0;
        }

        // Repeated stress test with worker failure.
        if (std::strcmp(argv[1], "stress2") == 0)
        {
            for (int i = 0; i < 10; ++i)
            {
                std::cout << "\nSTRESS TEST 2 - RUN "
                    << i + 1 << "/10\n";

                runWorkerFailureStressTests();
            }

            return 0;
        }

        std::cerr << "Invalid test argument.\n";

        return 1;
    }

    // Standard execution of all project tests.
    std::cout << "================================\n";
    std::cout << "       IKP PROJECT 4 TESTS       \n";
    std::cout << "================================\n";

    runSuite("ENUMS", runEnumsTests);
    runSuite("CONSTANTS", runConstantsTests);
    runSuite("REQUEST", runRequestTests);
    runSuite("REQUEST ENTRY", runRequestEntryTests);
    runSuite("WORKER ENTRY", runWorkerEntryTests);
    runSuite("MESSAGE HEADER", runMessageHeaderTests);
    runSuite("QUEUE", runQueueTests);
    runSuite("HASH MAP", runHashMapTests);

    runSuite("PROTOCOL", runProtocolTests);
    runSuite("PAYLOADS", runPayloadTests);
    runSuite("PAYLOAD CODEC", runPayloadCodecTests);
    runSuite("MESSAGE BUFFER", runMessageBufferTests);
    runSuite("WINSOCK CONTEXT", runWinsockContextTests);
    runSuite("SOCKET UTILS", runSocketUtilsTests);
    runSuite("SEND UTILS", runSendUtilsTests);
    runSuite("MESSAGE IO", runMessageIOTests);
    runSuite("NETWORK INTEGRATION", runNetworkIntegrationTests);
    runSuite("TCP LISTENER", runTcpListenerTests);
    runSuite("TCP CLIENT", runTcpClientTests);
    runSuite("WORKER REGISTRATION", runWorkerRegistrationTests);
    runSuite("REGISTRATION SERVER", runRegistrationServerTests);

    runSuite("CONNECTION HANDOFF", runConnectionHandoffTests);
    runSuite("TUR RECEIVER", runTurReceiverTests);
    runSuite("TWR RECEIVER", runTwrReceiverTests);
    runSuite("REQUEST REGISTRY", runRequestRegistryTests);
    runSuite("TUR REQUEST INTEGRATION", runTurRequestIntegrationTests);
    runSuite("WORKER REGISTRY", runWorkerRegistryTests);
    runSuite("TWR WORKER INTEGRATION", runTwrWorkerIntegrationTests);
    runSuite("RECEIVER SYSTEM INTEGRATION", runReceiverSystemIntegrationTests);

    runSuite("PRIORITY SCHEDULER", runPrioritySchedulerTests);
    runSuite("REQUEST REGISTRY DISPATCH", runRequestRegistryDispatchTests);
    runSuite("REQUEST REGISTRY ASSIGNMENT", runRequestRegistryAssignmentTests);
    runSuite("WORKER REGISTRY DISPATCH", runWorkerRegistryDispatchTests);
    runSuite("WORKER REGISTRY SESSION", runWorkerRegistrySessionTests);
    runSuite("ASSIGNMENT SENDER", runAssignmentSenderTests);
    runSuite("DISPATCHER", runDispatcherTests);
    runSuite("DISPATCHER THREAD", runDispatcherThreadTests);
    runSuite("DISPATCHER SYSTEM INTEGRATION", runDispatcherSystemIntegrationTests);

    runSuite("REQUEST PROCESSOR", runRequestProcessorTests);
    runSuite("WORKER PROCESSING THREAD", runWorkerProcessingThreadTests);
    runSuite("REQUEST REGISTRY COMPLETION", runRequestRegistryCompletionTests);
    runSuite("TWR RESULT INTEGRATION", runTwrResultIntegrationTests);
    runSuite("REQUEST REGISTRY RESPONSE", runRequestRegistryResponseTests);
    runSuite("RESPONSE THREAD", runResponseThreadTests);
    runSuite("USER RESPONSE RECEIVER", runUserResponseReceiverTests);
    runSuite("REQUEST PROCESSING INTEGRATION", runRequestProcessingIntegrationTests);

    runSuite("WORKER HEARTBEAT THREAD", runWorkerHeartbeatThreadTests);
    runSuite("WORKER THREAD INTEGRATION", runWorkerThreadIntegrationTests);
    runSuite("WORKER REGISTRY HEARTBEAT", runWorkerRegistryHeartbeatTests);
    runSuite("WORKER MONITOR THREAD", runWorkerMonitorThreadTests);
    runSuite("WORKER REGISTRY RECOVERY", runWorkerRegistryRecoveryTests);
    runSuite("WORKER RECOVERY INTEGRATION", runWorkerRecoveryIntegrationTests);
    runSuite("WORKER RECONNECT", runWorkerReconnectTests);

    runSuite("SHUTDOWN STATE", runShutdownStateTests);
    runSuite("TUR SHUTDOWN", runTurShutdownTests);
    runSuite("REQUEST REGISTRY DRAINING", runRequestRegistryDrainingTests);
    runSuite("REQUEST CANCELLATION", runRequestCancellationTests);
    runSuite("RESPONSE CANCELLATION", runResponseCancellationTests);
    runSuite("SHUTDOWN COORDINATOR", runShutdownCoordinatorTests);
    runSuite("SHUTDOWN RESOURCES", runShutdownResourceTests);
    runSuite("SHUTDOWN RECOVERY INTEGRATION", runShutdownRecoveryIntegrationTests);

    runSuite("STRESS INFRASTRUCTURE", runStressInfrastructureTests);
    runSuite("WORKER FAILURE STRESS", runWorkerFailureStressTests);

    std::cout << "\n================================\n";
    std::cout << "All tests passed successfully.\n";
    std::cout << "================================\n";

    return 0;
}