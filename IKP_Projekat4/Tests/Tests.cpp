#include <iostream>
#include "TestSuites.h"

int main()
{
    std::cout << "================================\n";
    std::cout << "       IKP PROJECT 4 TESTS       \n";
    std::cout << "================================\n\n";

    std::cout << "[ENUMS]\n";
    runEnumsTests();

    std::cout << "\n[CONSTANTS]\n";
    runConstantsTests();

    std::cout << "\n[REQUEST]\n";
    runRequestTests();

    std::cout << "\n[REQUEST ENTRY]\n";
    runRequestEntryTests();

    std::cout << "\n[WORKER ENTRY]\n";
    runWorkerEntryTests();

    std::cout << "\n[MESSAGE HEADER]\n";
    runMessageHeaderTests();

    std::cout << "\n[QUEUE]\n";
    runQueueTests();

    std::cout << "\n[HASH MAP]\n";
    runHashMapTests();

    std::cout << "\n[PROTOCOL]\n";
    runProtocolTests();

    std::cout << "\n[PAYLOADS]\n";
    runPayloadTests();

    std::cout << "\n[PAYLOAD CODEC]\n";
    runPayloadCodecTests();

    std::cout << "\n[MESSAGE BUFFER]\n";
    runMessageBufferTests();

    std::cout << "\n[WINSOCK CONTEXT]\n";
    runWinsockContextTests();

    std::cout << "\n[SOCKET UTILS]\n";
    runSocketUtilsTests();

    std::cout << "\n[SEND UTILS]\n";
    runSendUtilsTests();

    std::cout << "\n[MESSAGE IO]\n";
    runMessageIOTests();

    std::cout << "\n[NETWORK INTEGRATION]\n";
    runNetworkIntegrationTests();

    std::cout << "\n[TCP LISTENER]\n";
    runTcpListenerTests();

    std::cout << "\n[TCP CLIENT]\n";
    runTcpClientTests();

    std::cout << "\n[WORKER REGISTRATION]\n";
    runWorkerRegistrationTests();

    std::cout << "\n[REGISTRATION SERVER]\n";
    runRegistrationServerTests();

    std::cout << "\n[CONNECTION HANDOFF]\n";
    runConnectionHandoffTests();

    std::cout << "\n[TUR RECEIVER]\n";
    runTurReceiverTests();

    std::cout << "\n[TWR RECEIVER]\n";
    runTwrReceiverTests();

    std::cout << "\n[REQUEST REGISTRY]\n";
    runRequestRegistryTests();

    std::cout << "\n[TUR REQUEST INTEGRATION]\n";
    runTurRequestIntegrationTests();

    std::cout << "\n[WORKER REGISTRY]\n";
    runWorkerRegistryTests();

    std::cout << "\n[TWR WORKER INTEGRATION]\n";
    runTwrWorkerIntegrationTests();

    std::cout << "\n[RECEIVER SYSTEM INTEGRATION]\n";
    runReceiverSystemIntegrationTests();

    std::cout << "\n[PRIORITY SCHEDULER]\n";
    runPrioritySchedulerTests();

    std::cout << "\n[REQUEST REGISTRY DISPATCH]\n";
    runRequestRegistryDispatchTests();

    std::cout << "\n[REQUEST REGISTRY ASSIGNMENT]\n";
    runRequestRegistryAssignmentTests();

    std::cout << "\n[WORKER REGISTRY DISPATCH]\n";
    runWorkerRegistryDispatchTests();

    std::cout << "\n[WORKER REGISTRY SESSION]\n";
    runWorkerRegistrySessionTests();

    std::cout << "\n[ASSIGNMENT SENDER]\n";
    runAssignmentSenderTests();

    std::cout << "\n[DISPATCHER]\n";
    runDispatcherTests();

    std::cout << "\n[DISPATCHER THREAD]\n";
    runDispatcherThreadTests();

    std::cout << "\n[DISPATCHER SYSTEM INTEGRATION]\n";
    runDispatcherSystemIntegrationTests();

    std::cout << "\n[REQUEST PROCESSOR]\n";
    runRequestProcessorTests();

    std::cout << "\n[WORKER PROCESSING THREAD]\n";
    runWorkerProcessingThreadTests();

    std::cout << "\n[REQUEST REGISTRY COMPLETION]\n";
    runRequestRegistryCompletionTests();

    std::cout << "\n[TWR RESULT INTEGRATION]\n";
    runTwrResultIntegrationTests();

    std::cout << "\n[REQUEST REGISTRY RESPONSE]\n";
    runRequestRegistryResponseTests();

    std::cout << "\n[RESPONSE THREAD]\n";
    runResponseThreadTests();

    std::cout << "\n[USER RESPONSE RECEIVER]\n";
    runUserResponseReceiverTests();

    std::cout << "\n[REQUEST PROCESSING INTEGRATION]\n";
    runRequestProcessingIntegrationTests();

    std::cout << "\n[WORKER HEARTBEAT THREAD]\n";
    runWorkerHeartbeatThreadTests();

    std::cout << "\n[WORKER THREAD INTEGRATION]\n";
    runWorkerThreadIntegrationTests();

    std::cout << "\n[WORKER REGISTRY HEARTBEAT]\n";
    runWorkerRegistryHeartbeatTests();

    std::cout << "\n[WORKER MONITOR THREAD]\n";
    runWorkerMonitorThreadTests();

    std::cout << "\n[WORKER REGISTRY RECOVERY]\n";
    runWorkerRegistryRecoveryTests();

    std::cout << "\n[WORKER RECOVERY INTEGRATION]\n";
    runWorkerRecoveryIntegrationTests();

    std::cout << "\n[WORKER RECONNECT]\n";
    runWorkerReconnectTests();

    std::cout << "\n[SHUTDOWN STATE]\n";
    runShutdownStateTests();

    std::cout << "\n[TUR SHUTDOWN]\n";
    runTurShutdownTests();

    std::cout << "\n[REQUEST REGISTRY DRAINING]\n";
    runRequestRegistryDrainingTests();

    std::cout << "\n[REQUEST CANCELLATION]\n";
    runRequestCancellationTests();

    std::cout << "\n[RESPONSE CANCELLATION]\n";
    runResponseCancellationTests();

    std::cout << "\n[SHUTDOWN COORDINATOR]\n";
    runShutdownCoordinatorTests();

    std::cout << "\n[SHUTDOWN RESOURCES]\n";
    runShutdownResourceTests();

    std::cout << "\n[SHUTDOWN RECOVERY INTEGRATION]\n";
    runShutdownRecoveryIntegrationTests();

    std::cout << "\n[STRESS INFRASTRUCTURE]\n";
    runStressInfrastructureTests();

    std::cout << "\n================================\n";
    std::cout << "All tests passed successfully.\n";
    std::cout << "================================\n";

    return 0;
}