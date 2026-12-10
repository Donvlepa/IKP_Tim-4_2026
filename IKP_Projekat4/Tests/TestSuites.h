#pragma once

// Core model and data structure tests.
void runEnumsTests();
void runConstantsTests();
void runRequestTests();
void runRequestEntryTests();
void runWorkerEntryTests();
void runMessageHeaderTests();
void runQueueTests();
void runHashMapTests();

// Protocol and networking tests.
void runProtocolTests();
void runPayloadTests();
void runPayloadCodecTests();
void runMessageBufferTests();
void runWinsockContextTests();
void runSocketUtilsTests();
void runSendUtilsTests();
void runMessageIOTests();
void runNetworkIntegrationTests();
void runTcpListenerTests();
void runTcpClientTests();
void runWorkerRegistrationTests();
void runRegistrationServerTests();

// Receiver and registry tests.
void runConnectionHandoffTests();
void runTurReceiverTests();
void runTwrReceiverTests();
void runRequestRegistryTests();
void runTurRequestIntegrationTests();
void runWorkerRegistryTests();
void runTwrWorkerIntegrationTests();
void runReceiverSystemIntegrationTests();

// Priority scheduling and dispatch tests.
void runPrioritySchedulerTests();
void runRequestRegistryDispatchTests();
void runRequestRegistryAssignmentTests();
void runWorkerRegistryDispatchTests();
void runWorkerRegistrySessionTests();
void runAssignmentSenderTests();
void runDispatcherTests();
void runDispatcherThreadTests();
void runDispatcherSystemIntegrationTests();

// Request processing and response tests.
void runRequestProcessorTests();
void runWorkerProcessingThreadTests();
void runRequestRegistryCompletionTests();
void runTwrResultIntegrationTests();
void runRequestRegistryResponseTests();
void runResponseThreadTests();
void runUserResponseReceiverTests();
void runRequestProcessingIntegrationTests();

// Worker fault tolerance tests.
void runWorkerHeartbeatThreadTests();
void runWorkerThreadIntegrationTests();
void runWorkerRegistryHeartbeatTests();
void runWorkerMonitorThreadTests();
void runWorkerRegistryRecoveryTests();
void runWorkerRecoveryIntegrationTests();
void runWorkerReconnectTests();

// Graceful shutdown tests.
void runShutdownStateTests();
void runTurShutdownTests();
void runRequestRegistryDrainingTests();
void runRequestCancellationTests();
void runResponseCancellationTests();
void runShutdownCoordinatorTests();
void runShutdownResourceTests();
void runShutdownRecoveryIntegrationTests();

// Stress and performance tests.
void runStressInfrastructureTests();
void runWorkerFailureStressTests();