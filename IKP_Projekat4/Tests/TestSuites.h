#pragma once

// Runs enumeration tests.
void runEnumsTests();

// Runs system constant tests.
void runConstantsTests();

// Runs request model tests.
void runRequestTests();

// Runs request entry tests.
void runRequestEntryTests();

// Runs worker entry tests.
void runWorkerEntryTests();

// Runs message header tests.
void runMessageHeaderTests();

// Runs linked queue tests.
void runQueueTests();

// Runs hash map tests.
void runHashMapTests();

// Runs protocol header tests.
void runProtocolTests();

// Runs payload model tests.
void runPayloadTests();

// Runs payload serialization tests.
void runPayloadCodecTests();

// Runs message buffer tests.
void runMessageBufferTests();

// Runs Winsock context tests.
void runWinsockContextTests();

// Runs socket utility tests.
void runSocketUtilsTests();

// Runs send utility tests.
void runSendUtilsTests();

// Runs network message input and output tests.
void runMessageIOTests();

// Runs network integration tests.
void runNetworkIntegrationTests();

// Runs TCP listener tests.
void runTcpListenerTests();

// Runs TCP client tests.
void runTcpClientTests();

// Runs worker registration tests.
void runWorkerRegistrationTests();

// Runs registration server tests.
void runRegistrationServerTests();

// Runs connection handoff tests.
void runConnectionHandoffTests();

// Runs TUR receiver tests.
void runTurReceiverTests();

// Runs TWR receiver tests.
void runTwrReceiverTests();

// Runs request registry tests.
void runRequestRegistryTests();

// Runs TUR request integration tests.
void runTurRequestIntegrationTests();

// Runs worker registry tests.
void runWorkerRegistryTests();

// Runs TWR worker registry integration tests.
void runTwrWorkerIntegrationTests();

// Runs complete receiver system integration tests.
void runReceiverSystemIntegrationTests();

// Runs priority scheduler tests.
void runPrioritySchedulerTests();

// Runs request dispatcher reservation tests.
void runRequestRegistryDispatchTests();

// Runs request assignment and requeue tests.
void runRequestRegistryAssignmentTests();

// Runs worker dispatcher reservation tests.
void runWorkerRegistryDispatchTests();

// Runs worker session protection tests.
void runWorkerRegistrySessionTests();

// Runs protected assignment sender tests.
void runAssignmentSenderTests();

// Runs dispatcher operation tests.
void runDispatcherTests();

// Runs dispatcher thread tests.
void runDispatcherThreadTests();

// Runs complete dispatcher system integration tests.
void runDispatcherSystemIntegrationTests();

// Runs deterministic request processing tests.
void runRequestProcessorTests();

// Runs worker processing thread tests.
void runWorkerProcessingThreadTests();

// Runs request registry completion tests.
void runRequestRegistryCompletionTests();

// Runs TWR result processing integration tests.
void runTwrResultIntegrationTests();

// Runs response queue and user session protection tests.
void runRequestRegistryResponseTests();

// Runs output thread tests.
void runResponseThreadTests();

// Runs user response receiver tests.
void runUserResponseReceiverTests();

// Runs complete request processing integration tests.
void runRequestProcessingIntegrationTests();

// Runs worker heartbeat thread tests.
void runWorkerHeartbeatThreadTests();

// Runs worker thread integration tests.
void runWorkerThreadIntegrationTests();

// Runs worker heartbeat timeout registry tests.
void runWorkerRegistryHeartbeatTests();

// Runs worker monitor thread tests.
void runWorkerMonitorThreadTests();

// Runs worker failure recovery tests.
void runWorkerRegistryRecoveryTests();

// Runs real TCP worker failure recovery tests.
void runWorkerRecoveryIntegrationTests();

// Runs worker reconnect and stale token cleanup tests.
void runWorkerReconnectTests();

// Runs shared shutdown state tests.
void runShutdownStateTests();

// Runs shutdown-aware TUR tests.
void runTurShutdownTests();

// Runs request draining and response tracking tests.
void runRequestRegistryDrainingTests();

// Runs shutdown timeout and request cancellation tests.
void runRequestCancellationTests();

// Runs cancellation response delivery tests.
void runResponseCancellationTests();