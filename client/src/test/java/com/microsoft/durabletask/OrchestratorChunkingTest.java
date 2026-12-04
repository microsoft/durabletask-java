// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask;

import com.google.protobuf.Int32Value;
import com.google.protobuf.StringValue;
import com.microsoft.durabletask.implementation.protobuf.OrchestratorService.*;

import io.grpc.*;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import com.microsoft.durabletask.implementation.protobuf.TaskHubSidecarServiceGrpc;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for the auto-chunking logic in {@link DurableTaskGrpcWorker}
 * including {@code completeOrchestratorTaskWithChunking} and {@code validateActionsSize}.
 */
public class OrchestratorChunkingTest {

    /**
     * In-process gRPC server that captures all OrchestratorResponse messages
     * sent to completeOrchestratorTask.
     */
    private final List<OrchestratorResponse> capturedResponses =
        Collections.synchronizedList(new ArrayList<>());
    private final List<String> abandonedTokens = new ArrayList<>();
    private final List<String> capturedWorkerIds = new ArrayList<>();

    private Server inProcessServer;
    private ManagedChannel inProcessChannel;

    @BeforeEach
    void setUp() throws Exception {
        String serverName = InProcessServerBuilder.generateName();

        inProcessServer = InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .intercept(new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                    capturedWorkerIds.add(headers.get(Metadata.Key.of("workerid", Metadata.ASCII_STRING_MARSHALLER)));
                    return next.startCall(call, headers);
                }
            })
            .addService(new TaskHubSidecarServiceGrpc.TaskHubSidecarServiceImplBase() {
                @Override
                public void completeOrchestratorTask(
                        OrchestratorResponse request,
                        StreamObserver<CompleteTaskResponse> responseObserver) {
                    capturedResponses.add(request);
                    responseObserver.onNext(CompleteTaskResponse.getDefaultInstance());
                    responseObserver.onCompleted();
                }

                @Override
                public void abandonTaskOrchestratorWorkItem(
                        AbandonOrchestrationTaskRequest request,
                        StreamObserver<AbandonOrchestrationTaskResponse> responseObserver) {
                    abandonedTokens.add(request.getCompletionToken());
                    responseObserver.onNext(AbandonOrchestrationTaskResponse.getDefaultInstance());
                    responseObserver.onCompleted();
                }
            })
            .build()
            .start();

        inProcessChannel = InProcessChannelBuilder.forName(serverName)
            .directExecutor()
            .build();
    }

    @AfterEach
    void tearDown() {
        if (inProcessChannel != null) {
            inProcessChannel.shutdownNow();
        }
        if (inProcessServer != null) {
            inProcessServer.shutdownNow();
        }
    }

    // ==================== validateActionsSize tests ====================

    @Test
    void workerIdsMatchPythonFormatAndRemainUniqueWhenSharingBuilderAndChannel() throws Exception {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder().grpcChannel(inProcessChannel);
        OrchestratorResponse response = OrchestratorResponse.getDefaultInstance();
        try (DurableTaskGrpcWorker first = builder.build();
             DurableTaskGrpcWorker second = builder.build()) {
            invokeChunkingMethod(first, response);
            invokeChunkingMethod(second, response);
            invokeChunkingMethod(first, response);
        }
        TaskHubSidecarServiceGrpc.newBlockingStub(inProcessChannel).completeOrchestratorTask(response);

        assertEquals(4, capturedWorkerIds.size());
        String firstId = capturedWorkerIds.get(0);
        String secondId = capturedWorkerIds.get(1);
        assertNotNull(firstId);
        assertNotNull(secondId);
        assertNotEquals(firstId, secondId, "Workers must not share an ID even when their channel and builder are shared");
        assertEquals(firstId, capturedWorkerIds.get(2), "A worker must retain its ID across requests");
        assertNull(capturedWorkerIds.get(3), "The underlying shared channel must not acquire a worker ID");
        for (String id : new String[] {firstId, secondId}) {
            String[] parts = id.split(":", -1);
            assertEquals(3, parts.length);
            assertEquals(InetAddress.getLocalHost().getHostName(), parts[0]);
            assertEquals(Long.toString(ProcessHandle.current().pid()), parts[1]);
            assertEquals(4, UUID.fromString(parts[2]).version());
        }
    }

    @Test
    void workerBuilder_defaultLargePayloadThreshold_matchesStorageDefault() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        assertEquals(256 * 1024, builder.largePayloadThresholdBytes);
    }

    @Test
    void chunking_defaultThreshold_doesNotRejectAggregateMediumPayloadFields() throws Exception {
        int chunkLimit = 1_048_576;
        String mediumPayload = "X".repeat(400_000);
        CompleteOrchestrationAction completion = CompleteOrchestrationAction.newBuilder()
            .setOrchestrationStatus(OrchestrationStatus.ORCHESTRATION_STATUS_COMPLETED)
            .setResult(StringValue.of(mediumPayload))
            .setDetails(StringValue.of(mediumPayload))
            .addCarryoverEvents(HistoryEvent.newBuilder()
                .setEventRaised(EventRaisedEvent.newBuilder().setInput(StringValue.of(mediumPayload))))
            .build();
        OrchestratorResponse response = OrchestratorResponse.newBuilder()
            .setInstanceId("medium-fields")
            .setCompletionToken("token")
            .addActions(OrchestratorAction.newBuilder().setCompleteOrchestration(completion))
            .build();
        assertTrue(response.getActions(0).getSerializedSize() > chunkLimit);
        try (DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, chunkLimit)) {
            invokeChunkingMethod(worker, response);
        }

        assertEquals(1, capturedResponses.size());
        assertEquals(completion, capturedResponses.get(0).getActions(0).getCompleteOrchestration(),
            "Fields between 256 KiB and 900 KB will be externalized, not rejected as oversized");
    }

    @Test
    void validateActionsSize_actionUnderLimit_returnsNull() throws Exception {
        OrchestratorAction smallAction = OrchestratorAction.newBuilder()
            .setScheduleTask(ScheduleTaskAction.newBuilder()
                .setName("SmallActivity")
                .setInput(StringValue.of("small"))
                .build())
            .build();

        List<OrchestratorAction> actions = Collections.singletonList(smallAction);
        TaskFailureDetails result = invokeValidateActionsSize(actions, 4_089_446);

        assertNull(result, "Small action should pass validation");
    }

    @Test
    void validateActionsSize_actionOverLimit_returnsFailureDetails() throws Exception {
        // Create an action with a large payload that exceeds the chunk limit
        String largePayload = new String(new char[2_000_000]).replace('\0', 'X');
        OrchestratorAction oversizedAction = OrchestratorAction.newBuilder()
            .setScheduleTask(ScheduleTaskAction.newBuilder()
                .setName("LargeActivity")
                .setInput(StringValue.of(largePayload))
                .build())
            .build();

        int smallChunkLimit = 1_048_576; // 1 MB
        List<OrchestratorAction> actions = Collections.singletonList(oversizedAction);
        TaskFailureDetails result = invokeValidateActionsSize(actions, smallChunkLimit);

        assertNotNull(result, "Oversized action should fail validation");
        assertTrue(result.getIsNonRetriable());
        assertTrue(result.getErrorMessage().contains("exceeds"));
        assertTrue(result.getErrorMessage().contains("large-payload externalization"));
    }

    @Test
    void validateActionsSize_emptyActions_returnsNull() throws Exception {
        List<OrchestratorAction> actions = Collections.emptyList();
        TaskFailureDetails result = invokeValidateActionsSize(actions, 4_089_446);
        assertNull(result);
    }

    @Test
    void validateActionsSize_multipleActions_oneOversized_returnsFailure() throws Exception {
        String largePayload = new String(new char[2_000_000]).replace('\0', 'X');
        OrchestratorAction smallAction = OrchestratorAction.newBuilder()
            .setScheduleTask(ScheduleTaskAction.newBuilder()
                .setName("Small").setInput(StringValue.of("ok")).build())
            .build();
        OrchestratorAction oversizedAction = OrchestratorAction.newBuilder()
            .setScheduleTask(ScheduleTaskAction.newBuilder()
                .setName("Big").setInput(StringValue.of(largePayload)).build())
            .build();

        List<OrchestratorAction> actions = new ArrayList<>();
        actions.add(smallAction);
        actions.add(oversizedAction);
        TaskFailureDetails result = invokeValidateActionsSize(actions, 1_048_576);

        assertNotNull(result);
        assertTrue(result.getIsNonRetriable());
    }

    // ==================== completeOrchestratorTaskWithChunking tests ====================

    @Test
    void chunking_responseUnderLimit_singleSend() throws Exception {
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(false, 4_089_446);

        OrchestratorResponse response = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("SmallActivity")
                    .setInput(StringValue.of("small-data"))
                    .build())
                .build())
            .build();

        invokeChunkingMethod(worker, response);

        assertEquals(1, capturedResponses.size(), "Should send single response");
        assertFalse(capturedResponses.get(0).getIsPartial());
        assertFalse(capturedResponses.get(0).hasChunkIndex());
    }

    @Test
    void chunking_responseOverLimit_multipleChunks() throws Exception {
        // Use a very small chunk limit so our actions exceed it
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, smallChunkLimit);

        // Create multiple actions that together exceed the chunk limit
        OrchestratorResponse.Builder responseBuilder = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token");

        // Each action ~200KB, create 10 = ~2MB total > 1MB limit
        for (int i = 0; i < 10; i++) {
            String payload = new String(new char[200_000]).replace('\0', (char) ('A' + i));
            responseBuilder.addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("Activity" + i)
                    .setInput(StringValue.of(payload))
                    .build())
                .build());
        }

        OrchestratorResponse response = responseBuilder.build();
        invokeChunkingMethod(worker, response);

        assertTrue(capturedResponses.size() > 1, "Should produce multiple chunks, got: " + capturedResponses.size());

        // All chunks except the last should have isPartial=true
        for (int i = 0; i < capturedResponses.size() - 1; i++) {
            assertTrue(capturedResponses.get(i).getIsPartial(),
                "Chunk " + i + " should be partial");
        }
        assertFalse(capturedResponses.get(capturedResponses.size() - 1).getIsPartial(),
            "Last chunk should not be partial");

        // All chunks should have chunkIndex set (isChunkedMode activates)
        for (int i = 0; i < capturedResponses.size(); i++) {
            assertTrue(capturedResponses.get(i).hasChunkIndex(),
                "Chunk " + i + " should have chunkIndex");
            assertEquals(i, capturedResponses.get(i).getChunkIndex().getValue());
        }

        // All actions should be accounted for
        int totalActions = 0;
        for (OrchestratorResponse chunk : capturedResponses) {
            totalActions += chunk.getActionsCount();
        }
        assertEquals(10, totalActions, "All 10 actions should be distributed across chunks");

        // All chunks should preserve instanceId and completionToken
        for (OrchestratorResponse chunk : capturedResponses) {
            assertEquals("test-instance", chunk.getInstanceId());
            assertEquals("token", chunk.getCompletionToken());
        }
    }

    @Test
    void chunking_singleOversizedAction_acceptedInFirstChunk_noChunkIndex() throws Exception {
        // A single action that exceeds the chunk limit should be accepted as the first
        // item in the chunk. When only one chunk is needed, isChunkedMode should be false
        // and no chunkIndex should be set.
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, smallChunkLimit);

        String largePayload = new String(new char[2_000_000]).replace('\0', 'Z');
        OrchestratorResponse response = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("OversizedActivity")
                    .setInput(StringValue.of(largePayload))
                    .build())
                .build())
            .build();

        invokeChunkingMethod(worker, response);

        assertEquals(1, capturedResponses.size(), "Single oversized action should produce one chunk");
        assertFalse(capturedResponses.get(0).getIsPartial(), "Should not be partial");
        // isChunkedMode should be false → no chunkIndex
        assertFalse(capturedResponses.get(0).hasChunkIndex(),
            "Single oversized action in one chunk should NOT have chunkIndex set (avoids confusing backend)");
    }

    @Test
    void chunking_oversizedFirstAction_alwaysAccepted() throws Exception {
        // The TryAddAction fix: even if the first action exceeds the chunk limit,
        // it should still be accepted (to avoid infinite loops)
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, smallChunkLimit);

        String largePayload = new String(new char[2_000_000]).replace('\0', 'X');
        OrchestratorResponse response = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("OversizedFirst")
                    .setInput(StringValue.of(largePayload))
                    .build())
                .build())
            .addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("Small")
                    .setInput(StringValue.of("tiny"))
                    .build())
                .build())
            .build();

        invokeChunkingMethod(worker, response);

        assertTrue(capturedResponses.size() >= 2,
            "Should produce at least 2 chunks (oversized first + small second)");

        // First chunk should contain the oversized action
        assertEquals(1, capturedResponses.get(0).getActionsCount(),
            "First chunk should contain exactly the oversized action");
        assertEquals("OversizedFirst",
            capturedResponses.get(0).getActions(0).getScheduleTask().getName());

        // Both actions accounted for
        int totalActions = 0;
        for (OrchestratorResponse chunk : capturedResponses) {
            totalActions += chunk.getActionsCount();
        }
        assertEquals(2, totalActions);
    }

    @Test
    void chunking_firstChunkPreservesTraceContext_subsequentChunksSendZeroEvents() throws Exception {
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, smallChunkLimit);

        OrchestrationTraceContext traceCtx = OrchestrationTraceContext.newBuilder()
            .setSpanID(StringValue.of("1234567890abcdef"))
            .build();

        OrchestratorResponse.Builder responseBuilder = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .setOrchestrationTraceContext(traceCtx);

        // Create enough actions to force multiple chunks
        for (int i = 0; i < 10; i++) {
            String payload = new String(new char[200_000]).replace('\0', (char) ('A' + i));
            responseBuilder.addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("Activity" + i)
                    .setInput(StringValue.of(payload))
                    .build())
                .build());
        }

        invokeChunkingMethod(worker, responseBuilder.build());

        assertTrue(capturedResponses.size() > 1, "Should have multiple chunks");

        // First chunk should have trace context (and no numEventsProcessed)
        assertTrue(capturedResponses.get(0).hasOrchestrationTraceContext(),
            "First chunk should preserve trace context");
        assertFalse(capturedResponses.get(0).hasNumEventsProcessed(),
            "First chunk should not have numEventsProcessed");

        // Subsequent chunks should have numEventsProcessed = 0
        for (int i = 1; i < capturedResponses.size(); i++) {
            assertTrue(capturedResponses.get(i).hasNumEventsProcessed(),
                "Chunk " + i + " should have numEventsProcessed");
            assertEquals(0, capturedResponses.get(i).getNumEventsProcessed().getValue(),
                "Subsequent chunks should have numEventsProcessed = 0");
        }
    }

    @Test
    void chunking_lpDisabled_oversizedAction_sendsFailureResponse() throws Exception {
        // When LP is disabled, validateActionsSize should reject oversized actions
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(false, smallChunkLimit);

        String largePayload = new String(new char[2_000_000]).replace('\0', 'X');
        OrchestratorResponse response = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("OversizedActivity")
                    .setInput(StringValue.of(largePayload))
                    .build())
                .build())
            .build();

        invokeChunkingMethod(worker, response);

        assertEquals(1, capturedResponses.size());
        OrchestratorResponse sent = capturedResponses.get(0);
        assertEquals(1, sent.getActionsCount());
        assertTrue(sent.getActions(0).hasCompleteOrchestration());
        assertEquals(OrchestrationStatus.ORCHESTRATION_STATUS_FAILED,
            sent.getActions(0).getCompleteOrchestration().getOrchestrationStatus());
        assertTrue(sent.getActions(0).getCompleteOrchestration().getFailureDetails().getIsNonRetriable());
    }

    @Test
    void chunking_lpEnabled_oversizedAction_skipsValidation() throws Exception {
        // When LP is enabled, validateActionsSize is skipped, so oversized actions just go through
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, smallChunkLimit);

        String largePayload = new String(new char[2_000_000]).replace('\0', 'Y');
        OrchestratorResponse response = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("OversizedActivity")
                    .setInput(StringValue.of(largePayload))
                    .build())
                .build())
            .build();

        invokeChunkingMethod(worker, response);

        // Should NOT be a failure response — should just be sent normally
        assertEquals(1, capturedResponses.size());
        OrchestratorResponse sent = capturedResponses.get(0);
        assertEquals(1, sent.getActionsCount());
        assertTrue(sent.getActions(0).hasScheduleTask(), "Should contain the original ScheduleTask, not a failure");
        assertEquals("OversizedActivity", sent.getActions(0).getScheduleTask().getName());
    }

    @Test
    void chunking_preservesCustomStatusAndRequiresHistory() throws Exception {
        int smallChunkLimit = 1_048_576; // 1 MB
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, smallChunkLimit);

        OrchestratorResponse.Builder responseBuilder = OrchestratorResponse.newBuilder()
            .setInstanceId("test-instance")
            .setCompletionToken("token")
            .setCustomStatus(StringValue.of("my-status"))
            .setRequiresHistory(true);

        for (int i = 0; i < 10; i++) {
            String payload = new String(new char[200_000]).replace('\0', (char) ('A' + i));
            responseBuilder.addActions(OrchestratorAction.newBuilder()
                .setScheduleTask(ScheduleTaskAction.newBuilder()
                    .setName("Activity" + i)
                    .setInput(StringValue.of(payload))
                    .build())
                .build());
        }

        invokeChunkingMethod(worker, responseBuilder.build());

        assertTrue(capturedResponses.size() > 1);
        for (OrchestratorResponse chunk : capturedResponses) {
            assertEquals("my-status", chunk.getCustomStatus().getValue());
            assertTrue(chunk.getRequiresHistory());
        }
    }

    // ==================== Builder tests ====================

    @Test
    void workerBuilder_setMaxChunkSizeBytes_valid() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        builder.setMaxChunkSizeBytes(1_048_576); // 1 MB - minimum
        assertEquals(1_048_576, builder.maxChunkSizeBytes);

        builder.setMaxChunkSizeBytes(4_089_446); // 3.9 MB - maximum
        assertEquals(4_089_446, builder.maxChunkSizeBytes);
    }

    @Test
    void workerBuilder_setMaxChunkSizeBytes_tooSmall_throws() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        assertThrows(IllegalArgumentException.class, () -> builder.setMaxChunkSizeBytes(1_000_000));
    }

    @Test
    void workerBuilder_setMaxChunkSizeBytes_tooLarge_throws() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        assertThrows(IllegalArgumentException.class, () -> builder.setMaxChunkSizeBytes(5_000_000));
    }

    @Test
    void workerBuilder_defaultMaxChunkSizeBytes() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        assertEquals(4_089_446, builder.maxChunkSizeBytes);
    }

    @Test
    void workerBuilder_setSupportsLargePayloads() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        assertFalse(builder.supportsLargePayloads);
        builder.setSupportsLargePayloads(true);
        assertTrue(builder.supportsLargePayloads);
    }

    @Test
    void workerBuilder_addInterceptor_nullThrows() {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        assertThrows(IllegalArgumentException.class, () -> builder.addInterceptor(null));
    }

    // ==================== Capability announcement tests ====================

    @Test
    void buildGetWorkItemsRequest_lpEnabled_includesCapability() throws Exception {
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(true, 4_089_446);
        GetWorkItemsRequest request = invokeGetWorkItemsRequest(worker);
        assertTrue(request.getCapabilitiesList().contains(
            WorkerCapability.WORKER_CAPABILITY_LARGE_PAYLOADS),
            "Should include WORKER_CAPABILITY_LARGE_PAYLOADS when LP is enabled");
    }

    @Test
    void buildGetWorkItemsRequest_lpDisabled_noCapability() throws Exception {
        DurableTaskGrpcWorker worker = buildWorkerWithChannel(false, 4_089_446);
        GetWorkItemsRequest request = invokeGetWorkItemsRequest(worker);
        assertFalse(request.getCapabilitiesList().contains(
            WorkerCapability.WORKER_CAPABILITY_LARGE_PAYLOADS),
            "Should NOT include WORKER_CAPABILITY_LARGE_PAYLOADS when LP is disabled");
    }

    @Test
    void completionRuntimeFailure_abandonsOriginalWorkItem() throws Exception {
        try (DurableTaskGrpcWorker worker = buildWithCompletionFailure(new IllegalStateException("Upload failed"))) {
            invokeCompletionRecovery(worker);
            assertEquals(Collections.singletonList("completion-token"), abandonedTokens);
            assertTrue(capturedResponses.isEmpty());
        }
    }

    @Test
    void completionGrpcFailure_propagatesToExistingReconnectLoop() throws Exception {
        StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("Disconnected").asRuntimeException();
        try (DurableTaskGrpcWorker worker = buildWithCompletionFailure(failure)) {
            InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                    () -> invokeCompletionRecovery(worker));
            assertSame(failure, thrown.getCause());
            assertTrue(abandonedTokens.isEmpty());
            assertTrue(capturedResponses.isEmpty());
        }
    }

    @Test
    void completionSuccess_doesNotAbandon() throws Exception {
        try (DurableTaskGrpcWorker worker = buildWorkerWithChannel(false, 4_089_446)) {
            invokeCompletionRecovery(worker);
            assertEquals(1, capturedResponses.size());
            assertTrue(abandonedTokens.isEmpty());
        }
    }

    private DurableTaskGrpcWorker buildWithCompletionFailure(RuntimeException failure) {
        return new DurableTaskGrpcWorkerBuilder().grpcChannel(inProcessChannel)
                .addInterceptor(new ClientInterceptor() {
                    @Override
                    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                            MethodDescriptor<ReqT, RespT> method, CallOptions options, Channel next) {
                        return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(
                                next.newCall(method, options)) {
                            @Override
                            public void sendMessage(ReqT message) {
                                if (method.getFullMethodName().endsWith("/CompleteOrchestratorTask")) {
                                    throw failure;
                                }
                                super.sendMessage(message);
                            }
                        };
                    }
                }).build();
    }

    private void invokeCompletionRecovery(DurableTaskGrpcWorker worker) throws Exception {
        Method method = DurableTaskGrpcWorker.class.getDeclaredMethod(
                "completeOrchestratorTaskOrAbandon", WorkItemStream.class, OrchestratorResponse.class);
        method.setAccessible(true);
        try (WorkItemStream stream = new WorkItemStream(false, java.time.Duration.ofSeconds(30))) {
            method.invoke(worker, stream, OrchestratorResponse.newBuilder()
                    .setInstanceId("completion-instance").setCompletionToken("completion-token").build());
        }
    }

    // ==================== Helpers ====================

    @Test
    void validateActionsSize_accountsForConfiguredTokenSize() throws Exception {
        OrchestratorAction action = OrchestratorAction.newBuilder().setScheduleTask(
            ScheduleTaskAction.newBuilder().setName("Echo").setInput(StringValue.of("x".repeat(2000)))).build();
        Method method = DurableTaskGrpcWorker.class.getDeclaredMethod(
            "validateActionsSize", List.class, int.class, boolean.class, int.class);
        method.setAccessible(true);
        for (int tokenSize : new int[] {160, 1024}) {
            try (DurableTaskGrpcWorker worker = new DurableTaskGrpcWorkerBuilder()
                    .grpcChannel(inProcessChannel).setLargePayloadTokenSizeBytes(tokenSize).build()) {
                Object failure = method.invoke(worker, java.util.Collections.singletonList(action), 512, true, 1024);
                assertEquals(tokenSize > 512, failure != null);
                OrchestratorAction small = action.toBuilder().setScheduleTask(
                    action.getScheduleTask().toBuilder().setInput(StringValue.of("short"))).build();
                Object expansionFailure = method.invoke(worker, java.util.Collections.singletonList(small), 512, true, 0);
                assertEquals(tokenSize > 512, expansionFailure != null);
            }
        }
        assertThrows(IllegalArgumentException.class,
            () -> new DurableTaskGrpcWorkerBuilder().setLargePayloadTokenSizeBytes(0));
    }

    private DurableTaskGrpcWorker buildWorkerWithChannel(boolean supportsLargePayloads, int maxChunkSizeBytes) {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder()
            .grpcChannel(inProcessChannel);
        builder.supportsLargePayloads = supportsLargePayloads;
        builder.maxChunkSizeBytes = maxChunkSizeBytes;
        return builder.build();
    }

    /**
     * Invokes the private validateActionsSize method via reflection.
     */
    @SuppressWarnings("unchecked")
    private TaskFailureDetails invokeValidateActionsSize(
            List<OrchestratorAction> actions, int maxChunkBytes) throws Exception {
        Method method = DurableTaskGrpcWorker.class.getDeclaredMethod(
            "validateActionsSize", List.class, int.class, boolean.class, int.class);
        method.setAccessible(true);
        try (DurableTaskGrpcWorker worker = buildWorkerWithChannel(false, maxChunkBytes)) {
            return (TaskFailureDetails) method.invoke(worker, actions, maxChunkBytes, false, 0);
        }
    }

    /**
     * Invokes the private completeOrchestratorTaskWithChunking method via reflection.
     */
    private void invokeChunkingMethod(DurableTaskGrpcWorker worker, OrchestratorResponse response) throws Exception {
        Method method = DurableTaskGrpcWorker.class.getDeclaredMethod(
            "completeOrchestratorTaskWithChunking", OrchestratorResponse.class);
        method.setAccessible(true);
        method.invoke(worker, response);
    }

    /**
     * Reads the getWorkItemsRequest field from the worker via reflection.
     */
    private GetWorkItemsRequest invokeGetWorkItemsRequest(DurableTaskGrpcWorker worker) throws Exception {
        Field field = DurableTaskGrpcWorker.class.getDeclaredField("getWorkItemsRequest");
        field.setAccessible(true);
        return (GetWorkItemsRequest) field.get(worker);
    }
}
