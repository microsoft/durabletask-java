// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask;

import com.google.protobuf.Int32Value;
import com.google.protobuf.StringValue;

import com.microsoft.durabletask.implementation.protobuf.TaskHubSidecarServiceGrpc;
import com.microsoft.durabletask.implementation.protobuf.OrchestratorService.*;
import com.microsoft.durabletask.implementation.protobuf.OrchestratorService.WorkItem.RequestCase;
import com.microsoft.durabletask.implementation.protobuf.TaskHubSidecarServiceGrpc.*;
import com.microsoft.durabletask.util.VersionUtils;

import io.grpc.*;
import io.grpc.ClientInterceptors;
import io.grpc.stub.MetadataUtils;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Task hub worker that connects to a sidecar process over gRPC to execute orchestrator and activity events.
 * Each instance sends a unique {@code hostname:pid:uuid} identifier in the {@code workerid}
 * gRPC header, retained across requests and reconnections even when the channel is shared.
 */
public final class DurableTaskGrpcWorker implements AutoCloseable {
    private static final int DEFAULT_PORT = 4001;
    private static final int ABANDONMENT_TIMEOUT_SECONDS = 5;
    static final int DEFAULT_MAX_WORK_ITEM_THREADS = 100;
    private static final Logger logger = Logger.getLogger(DurableTaskGrpcWorker.class.getPackage().getName());
    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger(0);
    private static final Duration DEFAULT_MAXIMUM_TIMER_INTERVAL = Duration.ofDays(3);

    private final HashMap<String, TaskOrchestrationFactory> orchestrationFactories = new HashMap<>();
    private final HashMap<String, TaskActivityFactory> activityFactories = new HashMap<>();
    private final HashMap<String, TaskEntityFactory> entityFactories = new HashMap<>();

    private final ManagedChannel managedSidecarChannel;
    private final DataConverter dataConverter;
    private final Duration maximumTimerInterval;
    private final DurableTaskGrpcWorkerVersioningOptions versioningOptions;
    private final ExceptionPropertiesProvider exceptionPropertiesProvider;
    private final int maxConcurrentEntityWorkItems;
    private final ExecutorService workItemExecutor;
    private final Set<WorkItemStream> recoverableStreams = new CopyOnWriteArraySet<>();
    private final CountDownLatch shutdown = new CountDownLatch(1);

    private final WorkItemFilter workItemFilter;
    private final GetWorkItemsRequest getWorkItemsRequest;

    private final TaskHubSidecarServiceBlockingStub sidecarClient;
    private final boolean supportsLargePayloads;
    private final boolean reconnectOnUnconfirmedAbandonment;
    private final int maxChunkSizeBytes;
    private final int largePayloadThresholdBytes;
    private final int largePayloadTokenSizeBytes;

    DurableTaskGrpcWorker(DurableTaskGrpcWorkerBuilder builder, WorkItemFilter workItemFilter) {
        Metadata workerHeaders = new Metadata();
        workerHeaders.put(Metadata.Key.of("workerid", Metadata.ASCII_STRING_MARSHALLER), createWorkerId());

        this.orchestrationFactories.putAll(builder.orchestrationFactories);
        this.activityFactories.putAll(builder.activityFactories);
        this.entityFactories.putAll(builder.entityFactories);
        this.maxConcurrentEntityWorkItems = builder.maxConcurrentEntityWorkItems;

        Channel sidecarGrpcChannel;
        if (builder.channel != null) {
            // The caller is responsible for managing the channel lifetime
            this.managedSidecarChannel = null;
            sidecarGrpcChannel = builder.channel;
        } else {
            // Construct our own channel using localhost + a port number
            int port = DEFAULT_PORT;
            if (builder.port > 0) {
                port = builder.port;
            }

            // Need to keep track of this channel so we can dispose it on close()
            this.managedSidecarChannel = ManagedChannelBuilder
                    .forAddress("localhost", port)
                    .usePlaintext()
                    .build();
            sidecarGrpcChannel = this.managedSidecarChannel;
        }

        // Include worker metadata on downstream calls made by registered interceptors.
        sidecarGrpcChannel = ClientInterceptors.intercept(
                sidecarGrpcChannel, MetadataUtils.newAttachHeadersInterceptor(workerHeaders));

        // Apply any registered interceptors (e.g., large payload externalization)
        if (!builder.interceptors.isEmpty()) {
            sidecarGrpcChannel = ClientInterceptors.intercept(sidecarGrpcChannel, builder.interceptors);
        }

        this.sidecarClient = TaskHubSidecarServiceGrpc.newBlockingStub(sidecarGrpcChannel);
        this.supportsLargePayloads = builder.supportsLargePayloads;
        this.reconnectOnUnconfirmedAbandonment = builder.reconnectOnUnconfirmedAbandonment;
        this.maxChunkSizeBytes = builder.maxChunkSizeBytes;
        this.largePayloadThresholdBytes = builder.largePayloadThresholdBytes;
        this.largePayloadTokenSizeBytes = builder.largePayloadTokenSizeBytes;
        this.dataConverter = builder.dataConverter != null ? builder.dataConverter : new JacksonDataConverter();
        this.maximumTimerInterval = builder.maximumTimerInterval != null ? builder.maximumTimerInterval : DEFAULT_MAXIMUM_TIMER_INTERVAL;
        this.versioningOptions = builder.versioningOptions;
        this.exceptionPropertiesProvider = builder.exceptionPropertiesProvider;
        int maxThreads = builder.maxWorkItemThreads > 0 ? builder.maxWorkItemThreads : DEFAULT_MAX_WORK_ITEM_THREADS;
        this.workItemExecutor = new ThreadPoolExecutor(
                0, maxThreads,
                60L, TimeUnit.SECONDS,
                new SynchronousQueue<>(),
                r -> {
                    Thread t = new Thread(r, "durabletask-worker-" + THREAD_COUNTER.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                },
                new ThreadPoolExecutor.CallerRunsPolicy());
        this.workItemFilter = workItemFilter;
        this.getWorkItemsRequest = buildGetWorkItemsRequest();
    }

    private static String createWorkerId() {
        try {
            // Java 8 has no ProcessHandle API; the runtime MXBean exposes the PID as pid@hostname.
            long processId = Long.parseLong(ManagementFactory.getRuntimeMXBean().getName().split("@", 2)[0]);
            return InetAddress.getLocalHost().getHostName() + ":" + processId + ":" + UUID.randomUUID();
        } catch (NumberFormatException e) {
            throw new IllegalStateException("Cannot determine the worker process ID.", e);
        } catch (UnknownHostException e) {
            throw new IllegalStateException("Cannot determine the hostname for the worker ID.", e);
        }
    }

    /**
     * Establishes a gRPC connection to the sidecar and starts processing work-items in the background.
     * <p>
     * This method retries continuously to establish a connection to the sidecar. If a connection fails,
     * a warning log message will be written and a new connection attempt will be made. This process
     * continues until either a connection succeeds or the process receives an interrupt signal.
     */
    public void start() {
        new Thread(this::startAndBlock).start();
    }

    /**
     * Stops accepting deliveries on recovery-enabled streams. Healthy streams stay open for
     * accepted work during the shared ten-second shutdown grace period; a stream already in
     * recovery is cancelled immediately. A caller-provided channel is not closed.
     */
    public void close() {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        this.shutdown.countDown();
        this.recoverableStreams.forEach(WorkItemStream::stopAccepting);
        try {
            for (WorkItemStream stream : this.recoverableStreams) {
                stream.awaitShutdownGrace(deadlineNanos);
            }
            this.workItemExecutor.shutdown();
            if (!this.workItemExecutor.awaitTermination(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                this.workItemExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            this.workItemExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            this.recoverableStreams.forEach(WorkItemStream::close);
        }

        if (this.managedSidecarChannel != null) {
            try {
                this.managedSidecarChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private String getSidecarAddress() {
        return this.sidecarClient.getChannel().authority();
    }

    /**
     * Establishes a gRPC connection to the sidecar and starts processing work-items on the current thread.
     * This method call blocks indefinitely, or until the current thread is interrupted.
     * <p>
     * Use can alternatively use the {@link #start} method to run orchestration processing in a background thread.
     * <p>
     * This method retries continuously to establish a connection to the sidecar. If a connection fails,
     * a warning log message will be written and a new connection attempt will be made. This process
     * continues until either a connection succeeds or the process receives an interrupt signal.
     */
    public void startAndBlock() {
        logger.log(Level.INFO, "Durable Task worker is connecting to sidecar at {0}.", this.getSidecarAddress());

        TaskOrchestrationExecutor taskOrchestrationExecutor = new TaskOrchestrationExecutor(
                this.orchestrationFactories,
                this.dataConverter,
                this.maximumTimerInterval,
                logger,
                this.versioningOptions,
                true,
                this.exceptionPropertiesProvider);
        TaskActivityExecutor taskActivityExecutor = new TaskActivityExecutor(
                this.activityFactories,
                this.dataConverter,
                logger);
        TaskEntityExecutor taskEntityExecutor = new TaskEntityExecutor(
                this.entityFactories,
                this.dataConverter,
                logger);

        AtomicInteger settlementBackoffSeconds = this.reconnectOnUnconfirmedAbandonment ? new AtomicInteger() : null;
        while (!Thread.currentThread().isInterrupted() && this.shutdown.getCount() != 0) {
            long retryDelayMillis = 0;
            WorkItemStream stream = new WorkItemStream(settlementBackoffSeconds, Duration.ofSeconds(30));
            try {
                if (this.reconnectOnUnconfirmedAbandonment) {
                    this.recoverableStreams.add(stream);
                    // Register before checking shutdown so close() cannot miss a new stream.
                    if (this.shutdown.getCount() == 0) {
                        return;
                    }
                }
                Iterator<WorkItem> workItemStream = stream.open(this.sidecarClient, this.getWorkItemsRequest);
                while (stream.canReadNext() && workItemStream.hasNext()) {
                    WorkItem workItem = workItemStream.next();
                    if (!stream.acceptDelivery()) {
                        return;
                    }
                    RequestCase requestType = workItem.getRequestCase();
                    if (requestType == RequestCase.ORCHESTRATORREQUEST) {
                        OrchestratorRequest orchestratorRequest = workItem.getOrchestratorRequest();

                        // If versioning is set, process it first to see if the orchestration should be executed.
                        boolean versioningFailed = false;
                        if (versioningOptions != null && versioningOptions.getVersion() != null) {
                            String version = Stream.concat(orchestratorRequest.getPastEventsList().stream(), orchestratorRequest.getNewEventsList().stream())
                                .filter(event -> event.getEventTypeCase() == HistoryEvent.EventTypeCase.EXECUTIONSTARTED)
                                .map(event -> event.getExecutionStarted().getVersion().getValue())
                                .findFirst()
                                .orElse(null);

                            if (version != null) {
                                int comparison = VersionUtils.compareVersions(version, versioningOptions.getVersion());

                                switch (versioningOptions.getMatchStrategy()) {
                                    case NONE:
                                        break;
                                    case STRICT:
                                        if (comparison != 0) {
                                            logger.log(Level.WARNING, String.format("The orchestration version '%s' does not match the worker version '%s'.", version, versioningOptions.getVersion()));
                                            versioningFailed = true;
                                        }
                                        break;
                                    case CURRENTOROLDER:
                                        if (comparison > 0) {
                                            logger.log(Level.WARNING, String.format("The orchestration version '%s' is greater than the worker version '%s'.", version, versioningOptions.getVersion()));
                                            versioningFailed = true;
                                        }
                                        break;
                                    default:
                                        logger.log(Level.SEVERE, String.format("Unknown version match strategy '%s'.", versioningOptions.getMatchStrategy()));
                                        versioningFailed = true;
                                        break;
                                }
                            }
                        }

                        // TODO: Run this on a worker pool thread: https://www.baeldung.com/thread-pool-java-and-guava
                        // TODO: Error handling
                        if (!versioningFailed) {
                            // Extract ExecutionStartedEvent and its timestamp for trace context
                            HistoryEvent startedHistoryEvent = Stream.concat(
                                    orchestratorRequest.getPastEventsList().stream(),
                                    orchestratorRequest.getNewEventsList().stream())
                                .filter(event -> event.getEventTypeCase() == HistoryEvent.EventTypeCase.EXECUTIONSTARTED)
                                .findFirst()
                                .orElse(null);

                            ExecutionStartedEvent startedEvent = startedHistoryEvent != null
                                    ? startedHistoryEvent.getExecutionStarted() : null;

                            TraceContext orchTraceCtx = (startedEvent != null && startedEvent.hasParentTraceContext())
                                    ? startedEvent.getParentTraceContext() : null;
                            String orchName = startedEvent != null ? startedEvent.getName() : "";

                            // Start the orchestration span BEFORE execution so child spans
                            // (activities, timers) are nested under it. Use setSpanId() to give
                            // all dispatches the same span ID for deduplication
                            // (matching .NET's SetSpanId pattern).
                            Span orchestrationSpan = null;
                            TraceContext orchestrationSpanContext = null;
                            if (orchTraceCtx != null) {
                                Map<String, String> orchSpanAttrs = new HashMap<>();
                                orchSpanAttrs.put(TracingHelper.ATTR_TYPE, TracingHelper.TYPE_ORCHESTRATION);
                                orchSpanAttrs.put(TracingHelper.ATTR_TASK_NAME, orchName);
                                orchSpanAttrs.put(TracingHelper.ATTR_INSTANCE_ID, orchestratorRequest.getInstanceId());

                                // Use ExecutionStartedEvent timestamp so the orchestration span
                                // covers the full lifecycle from creation to completion
                                Instant spanStartTime = startedHistoryEvent.hasTimestamp()
                                        ? DataConverter.getInstantFromTimestamp(startedHistoryEvent.getTimestamp())
                                        : null;

                                orchestrationSpan = TracingHelper.startSpanWithStartTime(
                                        TracingHelper.TYPE_ORCHESTRATION + ":" + orchName,
                                        orchTraceCtx,
                                        SpanKind.SERVER,
                                        orchSpanAttrs,
                                        spanStartTime);

                                // Use the same span ID across dispatches for deduplication.
                                // Priority: OrchestrationTraceContext.spanID (if populated by server),
                                // fallback: derive deterministically from parentTraceContext span ID.
                                String orchSpanId = null;
                                if (orchestratorRequest.hasOrchestrationTraceContext()
                                        && orchestratorRequest.getOrchestrationTraceContext().hasSpanID()
                                        && orchestratorRequest.getOrchestrationTraceContext().getSpanID().getValue() != null
                                        && !orchestratorRequest.getOrchestrationTraceContext().getSpanID().getValue().isEmpty()) {
                                    orchSpanId = orchestratorRequest.getOrchestrationTraceContext().getSpanID().getValue();
                                } else {
                                    // Derive from parent span ID by hashing with instance ID
                                    String parentSpanId = TracingHelper.extractSpanIdFromTraceparent(
                                            orchTraceCtx.getTraceParent());
                                    if (parentSpanId != null) {
                                        long hash = parentSpanId.hashCode() * 31L
                                                + orchestratorRequest.getInstanceId().hashCode();
                                        orchSpanId = String.format("%016x", hash);
                                    }
                                }
                                TracingHelper.setSpanId(orchestrationSpan, orchSpanId);

                                orchestrationSpanContext = TracingHelper.getCurrentTraceContext(orchestrationSpan);
                            }

                            TaskOrchestratorResult taskOrchestratorResult;
                            try {
                                taskOrchestratorResult = taskOrchestrationExecutor.execute(
                                    orchestratorRequest.getPastEventsList(),
                                    orchestratorRequest.getNewEventsList(),
                                    orchestrationSpanContext);
                            } catch (Throwable e) {
                                if (e instanceof Error) {
                                    throw (Error) e;
                                }
                                throw new RuntimeException(e);
                            }

                            // Only end (export) the orchestration span on the completion dispatch.
                            // Non-completion dispatches: span is started for child parenting but
                            // never ended, so it won't be exported by the SpanProcessor.
                            if (orchestrationSpan != null) {
                                boolean isCompleting = taskOrchestratorResult.getActions().stream()
                                    .anyMatch(a -> a.getOrchestratorActionTypeCase() == OrchestratorAction.OrchestratorActionTypeCase.COMPLETEORCHESTRATION
                                            || a.getOrchestratorActionTypeCase() == OrchestratorAction.OrchestratorActionTypeCase.TERMINATEORCHESTRATION);

                                if (isCompleting) {
                                    for (OrchestratorAction action : taskOrchestratorResult.getActions()) {
                                        if (action.getOrchestratorActionTypeCase() == OrchestratorAction.OrchestratorActionTypeCase.COMPLETEORCHESTRATION) {
                                            CompleteOrchestrationAction complete = action.getCompleteOrchestration();
                                            if (complete.getOrchestrationStatus() == OrchestrationStatus.ORCHESTRATION_STATUS_FAILED) {
                                                String errorMsg = complete.hasFailureDetails()
                                                        ? complete.getFailureDetails().getErrorMessage()
                                                        : "Orchestration failed";
                                                orchestrationSpan.setStatus(StatusCode.ERROR, errorMsg);
                                            }
                                            break;
                                        }
                                    }
                                    orchestrationSpan.end();
                                }
                                // Non-completion: intentionally NOT ending the span.
                                // Unended spans are not exported by the SpanProcessor.
                            }

                            OrchestratorResponse response = OrchestratorResponse.newBuilder()
                                    .setInstanceId(orchestratorRequest.getInstanceId())
                                    .addAllActions(taskOrchestratorResult.getActions())
                                    .setCustomStatus(StringValue.of(taskOrchestratorResult.getCustomStatus()))
                                    .setCompletionToken(workItem.getCompletionToken())
                                    .build();

                            this.completeOrchestratorTaskOrAbandon(stream, response);
                        } else {
                            switch(versioningOptions.getFailureStrategy()) {
                                case FAIL:
                                    CompleteOrchestrationAction completeAction = CompleteOrchestrationAction.newBuilder()
                                        .setOrchestrationStatus(OrchestrationStatus.ORCHESTRATION_STATUS_FAILED)
                                        .setFailureDetails(TaskFailureDetails.newBuilder()
                                            .setErrorType("VersionMismatch")
                                            .setErrorMessage("The orchestration version does not match the worker version.")
                                            .build())
                                        .build();

                                    OrchestratorAction action = OrchestratorAction.newBuilder()
                                        .setCompleteOrchestration(completeAction)
                                        .build();

                                    OrchestratorResponse response = OrchestratorResponse.newBuilder()
                                        .setInstanceId(orchestratorRequest.getInstanceId())
                                        .setCompletionToken(workItem.getCompletionToken())
                                        .addActions(action)
                                        .build();

                                    this.completeOrchestratorTaskOrAbandon(stream, response);
                                    break;
                                // Reject and default share the same behavior as it does not change the orchestration to a terminal state.
                                case REJECT:
                                default:
                                    stream.abandon(orchestratorRequest.getInstanceId(), () ->
                                        abandonmentClient().abandonTaskOrchestratorWorkItem(AbandonOrchestrationTaskRequest.newBuilder()
                                                .setCompletionToken(workItem.getCompletionToken()).build()));
                            }
                        }                        
                    } else if (requestType == RequestCase.ACTIVITYREQUEST) {
                        ActivityRequest activityRequest = workItem.getActivityRequest();
                        String activityInstanceId = activityRequest.getOrchestrationInstance().getInstanceId();

                        // Start a tracing span for this activity execution
                        TraceContext activityTraceCtx = activityRequest.hasParentTraceContext()
                                ? activityRequest.getParentTraceContext() : null;
                        Map<String, String> spanAttributes = new HashMap<>();
                        spanAttributes.put(TracingHelper.ATTR_TYPE, TracingHelper.TYPE_ACTIVITY);
                        spanAttributes.put(TracingHelper.ATTR_TASK_NAME, activityRequest.getName());
                        spanAttributes.put(TracingHelper.ATTR_INSTANCE_ID, activityInstanceId);
                        spanAttributes.put(TracingHelper.ATTR_TASK_ID, String.valueOf(activityRequest.getTaskId()));
                        Span activitySpan = TracingHelper.startSpan(
                                TracingHelper.TYPE_ACTIVITY + ":" + activityRequest.getName(),
                                activityTraceCtx,
                                SpanKind.SERVER,
                                spanAttributes);
                        Scope activityScope = activitySpan.makeCurrent();

                        String output = null;
                        TaskFailureDetails failureDetails = null;
                        Throwable activityError = null;
                        try {
                            output = taskActivityExecutor.execute(
                                activityRequest.getName(),
                                activityRequest.getInput().getValue(),
                                activityRequest.getTaskId());
                        } catch (Throwable e) {
                            activityError = e;
                            failureDetails = FailureDetails.fromException(
                                    e, this.exceptionPropertiesProvider).toProto();
                        } finally {
                            activityScope.close();
                            TracingHelper.endSpan(activitySpan, activityError);
                        }

                        ActivityResponse.Builder responseBuilder = ActivityResponse.newBuilder()
                                .setInstanceId(activityInstanceId)
                                .setTaskId(activityRequest.getTaskId())
                                .setCompletionToken(workItem.getCompletionToken());

                        if (output != null) {
                            responseBuilder.setResult(StringValue.of(output));
                        }

                        if (failureDetails != null) {
                            responseBuilder.setFailureDetails(failureDetails);
                        }

                        stream.completeInline(activityInstanceId, () -> this.sidecarClient.completeActivityTask(responseBuilder.build()),
                                () -> abandonmentClient().abandonTaskActivityWorkItem(AbandonActivityTaskRequest.newBuilder()
                                        .setCompletionToken(workItem.getCompletionToken()).build()));
                    } else if (requestType == RequestCase.ENTITYREQUEST) {
                        EntityBatchRequest entityRequest = workItem.getEntityRequest();
                        stream.submitEntity(this.workItemExecutor, entityRequest.getInstanceId(), () -> {
                            EntityBatchResult result = taskEntityExecutor.execute(entityRequest);
                            this.sidecarClient.completeEntityTask(result.toBuilder()
                                    .setCompletionToken(workItem.getCompletionToken()).build());
                        }, () -> abandonEntity(workItem));
                    } else if (requestType == RequestCase.ENTITYREQUESTV2) {
                        EntityRequest entityRequestV2 = workItem.getEntityRequestV2();
                        stream.submitEntity(this.workItemExecutor, entityRequestV2.getInstanceId(),
                            () -> {
                                // Convert V2 (history-based) format to V1 (flat) format
                                EntityBatchRequest.Builder batchBuilder = EntityBatchRequest.newBuilder()
                                        .setInstanceId(entityRequestV2.getInstanceId());
                                if (entityRequestV2.hasEntityState()) {
                                    batchBuilder.setEntityState(entityRequestV2.getEntityState());
                                }

                                List<OperationInfo> operationInfos = new ArrayList<>();
                                for (HistoryEvent event : entityRequestV2.getOperationRequestsList()) {
                                    if (event.hasEntityOperationSignaled()) {
                                        EntityOperationSignaledEvent signaled = event.getEntityOperationSignaled();
                                        OperationRequest.Builder opBuilder = OperationRequest.newBuilder()
                                                .setRequestId(signaled.getRequestId())
                                                .setOperation(signaled.getOperation());
                                        if (signaled.hasInput()) {
                                            opBuilder.setInput(signaled.getInput());
                                        }
                                        batchBuilder.addOperations(opBuilder.build());
                                        // Fire-and-forget: no response destination
                                        operationInfos.add(OperationInfo.newBuilder()
                                                .setRequestId(signaled.getRequestId())
                                                .build());
                                    } else if (event.hasEntityOperationCalled()) {
                                        EntityOperationCalledEvent called = event.getEntityOperationCalled();
                                        OperationRequest.Builder opBuilder = OperationRequest.newBuilder()
                                                .setRequestId(called.getRequestId())
                                                .setOperation(called.getOperation());
                                        if (called.hasInput()) {
                                            opBuilder.setInput(called.getInput());
                                        }
                                        batchBuilder.addOperations(opBuilder.build());
                                        // Two-way call: include response destination
                                        OperationInfo.Builder infoBuilder = OperationInfo.newBuilder()
                                                .setRequestId(called.getRequestId());
                                        if (called.hasParentInstanceId()) {
                                            OrchestrationInstance.Builder destBuilder = OrchestrationInstance.newBuilder()
                                                    .setInstanceId(called.getParentInstanceId().getValue());
                                            if (called.hasParentExecutionId()) {
                                                destBuilder.setExecutionId(StringValue.of(called.getParentExecutionId().getValue()));
                                            }
                                            infoBuilder.setResponseDestination(destBuilder.build());
                                        }
                                        operationInfos.add(infoBuilder.build());
                                    } else {
                                        logger.log(Level.WARNING,
                                                "Skipping unsupported history event type in ENTITYREQUESTV2: {0}",
                                                event.getEventTypeCase());
                                    }
                                }

                                EntityBatchRequest batchRequest = batchBuilder.build();
                                EntityBatchResult result = taskEntityExecutor.execute(batchRequest);

                                // Attach completion token and operation infos for response routing
                                EntityBatchResult.Builder responseBuilder = result.toBuilder()
                                        .setCompletionToken(workItem.getCompletionToken());
                                // Trim operationInfos to match actual result count
                                int resultCount = result.getResultsCount();
                                if (operationInfos.size() != resultCount) {
                                    logger.log(Level.WARNING,
                                            String.format("Entity '%s': operationInfos size (%d) does not match result count (%d). Trimming.",
                                                    entityRequestV2.getInstanceId(),
                                                    operationInfos.size(),
                                                    resultCount));
                                }
                                if (operationInfos.size() > resultCount) {
                                    responseBuilder.addAllOperationInfos(operationInfos.subList(0, resultCount));
                                } else {
                                    responseBuilder.addAllOperationInfos(operationInfos);
                                }
                                this.sidecarClient.completeEntityTask(responseBuilder.build());
                            }, () -> abandonEntity(workItem));
                    }
                    else if (requestType == RequestCase.HEALTHPING)
                    {
                        // No-op
                    } else {
                        logger.log(Level.WARNING, "Received and dropped an unknown '{0}' work-item from the sidecar.", requestType);
                    }
                }
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.UNAVAILABLE) {
                    logger.log(Level.INFO, "The sidecar at address {0} is unavailable. Will continue retrying.", this.getSidecarAddress());
                } else if (e.getStatus().getCode() == Status.Code.CANCELLED) {
                    logger.log(Level.INFO, "Durable Task worker has disconnected from {0}.", this.getSidecarAddress()); 
                } else {
                    logger.log(Level.WARNING, String.format("Unexpected failure connecting to %s", this.getSidecarAddress()), e);
                }

                retryDelayMillis = 5000;
            } finally {
                try {
                    // Even if a pending read failed, honor a drain that already owns this stream.
                    stream.finishDispatching();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    stream.close();
                    if (this.reconnectOnUnconfirmedAbandonment) {
                        this.recoverableStreams.remove(stream);
                    }
                }
            }

            if (Thread.currentThread().isInterrupted() || this.shutdown.getCount() == 0) {
                return;
            }
            if (stream.isDraining()) {
                // Spread a fleet's reconnects across the upper half of the backoff window.
                long windowMillis = TimeUnit.SECONDS.toMillis(stream.getReconnectWindowSeconds());
                retryDelayMillis = ThreadLocalRandom.current().nextLong(windowMillis / 2, windowMillis + 1);
                logger.log(Level.INFO, "Reconnecting after unconfirmed abandonment in {0} ms.", retryDelayMillis);
            }
            try {
                if (retryDelayMillis > 0 && this.shutdown.await(retryDelayMillis, TimeUnit.MILLISECONDS)) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void completeOrchestratorTaskOrAbandon(WorkItemStream stream, OrchestratorResponse response) {
        stream.completeInline(response.getInstanceId(), () -> this.completeOrchestratorTaskWithChunking(response),
                () -> abandonmentClient().abandonTaskOrchestratorWorkItem(AbandonOrchestrationTaskRequest.newBuilder()
                        .setCompletionToken(response.getCompletionToken()).build()));
    }

    private void abandonEntity(WorkItem workItem) {
        abandonmentClient().abandonTaskEntityWorkItem(AbandonEntityTaskRequest.newBuilder()
                .setCompletionToken(workItem.getCompletionToken()).build());
    }

    private TaskHubSidecarServiceBlockingStub abandonmentClient() {
        // Create the relative deadline at the point of use, not when the long-lived worker starts.
        return this.reconnectOnUnconfirmedAbandonment
                ? this.sidecarClient.withDeadlineAfter(ABANDONMENT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                : this.sidecarClient;
    }

    /**
     * Stops the current worker's listen loop, preventing any new orchestrator or activity events from being processed.
     */
    public void stop() {
        this.close();
    }

    /**
     * Returns the work item filter configured for this worker, or {@code null} if none.
     */
    WorkItemFilter getWorkItemFilter() {
        return this.workItemFilter;
    }

    private GetWorkItemsRequest buildGetWorkItemsRequest() {
        GetWorkItemsRequest.Builder builder = GetWorkItemsRequest.newBuilder();
        if (!this.entityFactories.isEmpty()) {
            // Signal to the sidecar that this worker can handle entity work items
            builder.setMaxConcurrentEntityWorkItems(this.maxConcurrentEntityWorkItems);
        }
        if (this.supportsLargePayloads) {
            builder.addCapabilities(WorkerCapability.WORKER_CAPABILITY_LARGE_PAYLOADS);
        }
        if (this.workItemFilter != null) {
            builder.setWorkItemFilters(toProtoWorkItemFilters(this.workItemFilter));
        }
        return builder.build();
    }

    /**
     * Validates that no single action's effective on-wire size exceeds the maximum chunk size.
     * <p>
     * When {@code largePayloadsEnabled} is true, this estimates the post-externalization size
     * by replacing the byte contribution of any StringValue payload field whose UTF-8 length
     * meets or exceeds {@code thresholdBytes} with a small blob-token placeholder. This lets
     * us keep the pre-send safety net in large-payload mode without falsely failing orchestrations
     * whose oversized content will be externalized by the gRPC interceptor.
     * <p>
     * If an oversized action is found, the orchestration is failed with a non-retriable error.
     */
    private TaskFailureDetails validateActionsSize(
            List<OrchestratorAction> actions,
            int maxChunkBytes,
            boolean largePayloadsEnabled,
            int thresholdBytes) {
        for (OrchestratorAction action : actions) {
            int rawSize = action.getSerializedSize();
            int effectiveSize = rawSize;
            if (largePayloadsEnabled) {
                effectiveSize = Math.max(0, rawSize - estimateExternalizationSavings(action, thresholdBytes));
            }
            if (effectiveSize > maxChunkBytes) {
                double maxMB = maxChunkBytes / 1024.0 / 1024.0;
                double actionMB = effectiveSize / 1024.0 / 1024.0;
                String advice = largePayloadsEnabled
                    ? "Large-payload externalization is enabled but the action still exceeds the limit after " +
                      "estimated externalization of string payload fields. Reduce non-string field sizes or " +
                      "increase the maximum chunk size."
                    : "Enable large-payload externalization to Azure Blob Storage to support oversized actions.";
                String errorMessage = String.format(
                    "A single orchestrator action of type %s with id %d exceeds the %.2fMB limit: %.2fMB. %s",
                    action.getOrchestratorActionTypeCase(), action.getId(), maxMB, actionMB, advice);
                return TaskFailureDetails.newBuilder()
                    .setErrorType("java.lang.IllegalStateException")
                    .setErrorMessage(errorMessage)
                    .setIsNonRetriable(true)
                    .build();
            }
        }
        return null;
    }

    /**
     * Estimates how many bytes would be saved from this action's serialized size if the
     * large-payload interceptor externalized every StringValue payload field whose UTF-8 byte
     * length meets or exceeds {@code thresholdBytes}. Mirrors the set of fields that
     * {@code LargePayloadInterceptor.externalizeOrchestratorAction} walks, so the savings
     * estimate stays aligned with actual externalization behavior.
     */
    private int estimateExternalizationSavings(OrchestratorAction action, int thresholdBytes) {
        int savings = 0;
        switch (action.getOrchestratorActionTypeCase()) {
            case COMPLETEORCHESTRATION: {
                CompleteOrchestrationAction c = action.getCompleteOrchestration();
                savings += stringValueSavings(c.hasResult() ? c.getResult() : null, thresholdBytes);
                savings += stringValueSavings(c.hasDetails() ? c.getDetails() : null, thresholdBytes);
                for (int i = 0; i < c.getCarryoverEventsCount(); i++) {
                    savings += historyEventExternalizationSavings(c.getCarryoverEvents(i), thresholdBytes);
                }
                if (c.hasFailureDetails()) {
                    savings += failureDetailsSavings(c.getFailureDetails(), thresholdBytes);
                }
                break;
            }
            case TERMINATEORCHESTRATION: {
                TerminateOrchestrationAction t = action.getTerminateOrchestration();
                savings += stringValueSavings(t.hasReason() ? t.getReason() : null, thresholdBytes);
                break;
            }
            case SCHEDULETASK: {
                ScheduleTaskAction s = action.getScheduleTask();
                savings += stringValueSavings(s.hasInput() ? s.getInput() : null, thresholdBytes);
                break;
            }
            case CREATESUBORCHESTRATION: {
                CreateSubOrchestrationAction sub = action.getCreateSubOrchestration();
                savings += stringValueSavings(sub.hasInput() ? sub.getInput() : null, thresholdBytes);
                break;
            }
            case SENDEVENT: {
                SendEventAction se = action.getSendEvent();
                savings += stringValueSavings(se.hasData() ? se.getData() : null, thresholdBytes);
                break;
            }
            case SENDENTITYMESSAGE: {
                SendEntityMessageAction em = action.getSendEntityMessage();
                if (em.hasEntityOperationSignaled()) {
                    com.microsoft.durabletask.implementation.protobuf.OrchestratorService
                        .EntityOperationSignaledEvent sig = em.getEntityOperationSignaled();
                    savings += stringValueSavings(sig.hasInput() ? sig.getInput() : null, thresholdBytes);
                } else if (em.hasEntityOperationCalled()) {
                    com.microsoft.durabletask.implementation.protobuf.OrchestratorService
                        .EntityOperationCalledEvent called = em.getEntityOperationCalled();
                    savings += stringValueSavings(called.hasInput() ? called.getInput() : null, thresholdBytes);
                }
                break;
            }
            default:
                break;
        }
        return savings;
    }

    private int historyEventExternalizationSavings(
            com.microsoft.durabletask.implementation.protobuf.OrchestratorService.HistoryEvent e,
            int thresholdBytes) {
        int savings = 0;
        if (e.hasExecutionStarted()) {
            savings += stringValueSavings(
                e.getExecutionStarted().hasInput() ? e.getExecutionStarted().getInput() : null, thresholdBytes);
        }
        if (e.hasExecutionCompleted()) {
            com.microsoft.durabletask.implementation.protobuf.OrchestratorService.ExecutionCompletedEvent ec =
                e.getExecutionCompleted();
            savings += stringValueSavings(ec.hasResult() ? ec.getResult() : null, thresholdBytes);
            if (ec.hasFailureDetails()) {
                savings += failureDetailsSavings(ec.getFailureDetails(), thresholdBytes);
            }
        }
        if (e.hasEventRaised()) {
            savings += stringValueSavings(
                e.getEventRaised().hasInput() ? e.getEventRaised().getInput() : null, thresholdBytes);
        }
        if (e.hasTaskScheduled()) {
            savings += stringValueSavings(
                e.getTaskScheduled().hasInput() ? e.getTaskScheduled().getInput() : null, thresholdBytes);
        }
        if (e.hasTaskCompleted()) {
            savings += stringValueSavings(
                e.getTaskCompleted().hasResult() ? e.getTaskCompleted().getResult() : null, thresholdBytes);
        }
        if (e.hasTaskFailed() && e.getTaskFailed().hasFailureDetails()) {
            savings += failureDetailsSavings(e.getTaskFailed().getFailureDetails(), thresholdBytes);
        }
        if (e.hasSubOrchestrationInstanceCreated()) {
            savings += stringValueSavings(
                e.getSubOrchestrationInstanceCreated().hasInput()
                    ? e.getSubOrchestrationInstanceCreated().getInput() : null,
                thresholdBytes);
        }
        if (e.hasSubOrchestrationInstanceCompleted()) {
            savings += stringValueSavings(
                e.getSubOrchestrationInstanceCompleted().hasResult()
                    ? e.getSubOrchestrationInstanceCompleted().getResult() : null,
                thresholdBytes);
        }
        if (e.hasSubOrchestrationInstanceFailed() && e.getSubOrchestrationInstanceFailed().hasFailureDetails()) {
            savings += failureDetailsSavings(e.getSubOrchestrationInstanceFailed().getFailureDetails(), thresholdBytes);
        }
        if (e.hasEventSent()) {
            savings += stringValueSavings(
                e.getEventSent().hasInput() ? e.getEventSent().getInput() : null, thresholdBytes);
        }
        if (e.hasGenericEvent()) {
            savings += stringValueSavings(
                e.getGenericEvent().hasData() ? e.getGenericEvent().getData() : null, thresholdBytes);
        }
        if (e.hasContinueAsNew()) {
            savings += stringValueSavings(
                e.getContinueAsNew().hasInput() ? e.getContinueAsNew().getInput() : null, thresholdBytes);
        }
        if (e.hasExecutionTerminated()) {
            savings += stringValueSavings(
                e.getExecutionTerminated().hasInput() ? e.getExecutionTerminated().getInput() : null, thresholdBytes);
        }
        if (e.hasExecutionSuspended()) {
            savings += stringValueSavings(
                e.getExecutionSuspended().hasInput() ? e.getExecutionSuspended().getInput() : null, thresholdBytes);
        }
        if (e.hasExecutionResumed()) {
            savings += stringValueSavings(
                e.getExecutionResumed().hasInput() ? e.getExecutionResumed().getInput() : null, thresholdBytes);
        }
        if (e.hasEntityOperationSignaled()) {
            savings += stringValueSavings(
                e.getEntityOperationSignaled().hasInput() ? e.getEntityOperationSignaled().getInput() : null,
                thresholdBytes);
        }
        if (e.hasEntityOperationCalled()) {
            savings += stringValueSavings(
                e.getEntityOperationCalled().hasInput() ? e.getEntityOperationCalled().getInput() : null,
                thresholdBytes);
        }
        if (e.hasEntityOperationCompleted()) {
            savings += stringValueSavings(
                e.getEntityOperationCompleted().hasOutput() ? e.getEntityOperationCompleted().getOutput() : null,
                thresholdBytes);
        }
        return savings;
    }

    private int failureDetailsSavings(
            TaskFailureDetails fd, int thresholdBytes) {
        if (fd == null) return 0;
        int savings = 0;
        if (fd.hasStackTrace()) {
            savings += stringValueSavings(fd.getStackTrace(), thresholdBytes);
        }
        if (fd.hasInnerFailure()) {
            savings += failureDetailsSavings(fd.getInnerFailure(), thresholdBytes);
        }
        return savings;
    }

    /**
     * Returns the bytes saved if a StringValue whose UTF-8 byte length meets or exceeds
     * {@code thresholdBytes} is replaced by a blob-reference token. Negative savings
     * account for tokens longer than the original value.
     * Zero if the value is null, empty, or below the threshold.
     * <p>
     * Uses the same UTF-8 byte-counting logic as {@code LargePayloadInterceptor.utf8ByteLength}
     * to ensure the estimation threshold and the interceptor's externalization threshold
     * are compared in consistent units.
     */
    private int stringValueSavings(StringValue sv, int thresholdBytes) {
        if (sv == null) return 0;
        String v = sv.getValue();
        if (v == null || v.isEmpty()) return 0;
        int n = utf8ByteLength(v);
        if (n < thresholdBytes) return 0;
        return n - this.largePayloadTokenSizeBytes;
    }

    /**
     * Computes the UTF-8 encoded byte length of a string without allocating a byte array.
     * Mirrors {@code LargePayloadInterceptor.utf8ByteLength} to keep estimation consistent
     * with actual externalization decisions.
     */
    private static int utf8ByteLength(String s) {
        int count = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c <= 0x7F) {
                count++;
            } else if (c <= 0x7FF) {
                count += 2;
            } else if (Character.isHighSurrogate(c)) {
                count += 4;
                i++; // skip the low surrogate
            } else {
                count += 3;
            }
        }
        return count;
    }

    /**
     * Completes an orchestrator task with automatic chunking if the response exceeds the maximum chunk size.
     * Matches the .NET SDK's CompleteOrchestratorTaskWithChunkingAsync behavior.
     * <p>
     * <b>Deprecation notice:</b> this method relies on the proto fields
     * {@code OrchestratorResponse.isPartial} and {@code OrchestratorResponse.chunkIndex}, which are
     * marked {@code [deprecated=true]} in {@code orchestrator_service.proto}. Azure Durable Task
     * Scheduler does not buffer chunks: a request with {@code isPartial=true} or a present
     * {@code chunkIndex} fails the orchestration with a non-retriable error, even if the RPC
     * returns {@code OK}. Disconnecting does not undo that failure. Other sidecars may support
     * the legacy chunk format. For DTS, use large-payload externalization rather than relying
     * on chunking (see {@link DurableTaskGrpcWorkerBuilder#setSupportsLargePayloads(boolean)}).
     */
    private void completeOrchestratorTaskWithChunking(OrchestratorResponse response) {
        int maxChunkBytes = this.maxChunkSizeBytes;

        // Always run pre-send validation. In large-payload mode we use an effective
        // size that accounts for StringValue fields the interceptor will externalize,
        // so the check still catches oversized non-externalizable content (e.g. tags
        // maps, large repeated sub-messages) without false-positive failing actions
        // whose big payload fields are about to be replaced by blob-reference tokens.
        TaskFailureDetails validationFailure = validateActionsSize(
            response.getActionsList(),
            maxChunkBytes,
            this.supportsLargePayloads,
            this.largePayloadThresholdBytes);
        if (validationFailure != null) {
            OrchestratorResponse failureResponse = OrchestratorResponse.newBuilder()
                .setInstanceId(response.getInstanceId())
                .setCompletionToken(response.getCompletionToken())
                .addActions(OrchestratorAction.newBuilder()
                    .setCompleteOrchestration(CompleteOrchestrationAction.newBuilder()
                        .setOrchestrationStatus(OrchestrationStatus.ORCHESTRATION_STATUS_FAILED)
                        .setFailureDetails(validationFailure)
                        .build())
                    .build())
                .build();
            this.sidecarClient.completeOrchestratorTask(failureResponse);
            return;
        }

        // Fast path: response fits in one message
        if (response.getSerializedSize() <= maxChunkBytes) {
            this.sidecarClient.completeOrchestratorTask(response);
            return;
        }

        // Chunking path: split actions into multiple gRPC calls
        List<OrchestratorAction> allActions = new ArrayList<>(response.getActionsList());
        int actionsCompleted = 0;
        int chunkIndex = 0;
        boolean isPartial = true;
        boolean isChunkedMode = false;
        boolean hasTraceContext = response.hasOrchestrationTraceContext();

        while (isPartial) {
            OrchestratorResponse.Builder chunk = OrchestratorResponse.newBuilder()
                .setInstanceId(response.getInstanceId())
                .setCompletionToken(response.getCompletionToken())
                .setRequiresHistory(response.getRequiresHistory());
            if (response.hasCustomStatus()) {
                chunk.setCustomStatus(response.getCustomStatus());
            }

            // Compute envelope overhead once per chunk (empty chunk + overhead fields)
            int envelopeOverhead = estimateChunkSerializedSize(
                chunk,
                chunkIndex,
                hasTraceContext,
                response.getOrchestrationTraceContext());
            int runningSize = envelopeOverhead;

            while (actionsCompleted < allActions.size()) {
                OrchestratorAction nextAction = allActions.get(actionsCompleted);
                int actionMsgSize = nextAction.getSerializedSize();
                int actionWireSize = actionMsgSize + protobufTagVarintOverhead(actionMsgSize);

                int newEstimatedSize = runningSize + actionWireSize;

                // Well under the limit — accept without expensive check
                if (newEstimatedSize <= (int)(maxChunkBytes * 0.99)) {
                    chunk.addActions(nextAction);
                    runningSize = newEstimatedSize;
                    actionsCompleted++;
                    continue;
                }

                // Near or over limit — fall back to accurate clone+build check
                chunk.addActions(nextAction);
                int accurateSize = estimateChunkSerializedSize(
                    chunk,
                    chunkIndex,
                    hasTraceContext,
                    response.getOrchestrationTraceContext());

                // Always accept the first action in an empty chunk to avoid infinite loops
                if (accurateSize > maxChunkBytes && chunk.getActionsCount() > 1) {
                    chunk.removeActions(chunk.getActionsCount() - 1);
                    break;
                }

                runningSize = accurateSize;
                actionsCompleted++;
            }

            isPartial = actionsCompleted < allActions.size();
            chunk.setIsPartial(isPartial);

            // Only activate chunked mode when we actually need multiple chunks.
            // A single oversized action that fits in one chunk should be sent as
            // non-chunked to avoid backend issues with ChunkIndex=0 + IsPartial=false.
            if (isPartial) {
                isChunkedMode = true;
            }
            if (isChunkedMode) {
                chunk.setChunkIndex(Int32Value.of(chunkIndex));
            }

            if (chunkIndex == 0) {
                // First chunk: preserve trace context, null numEventsProcessed
                if (response.hasOrchestrationTraceContext()) {
                    chunk.setOrchestrationTraceContext(response.getOrchestrationTraceContext());
                }
            } else {
                chunk.setNumEventsProcessed(Int32Value.of(0));
            }

            chunkIndex++;
            this.sidecarClient.completeOrchestratorTask(chunk.build());
        }
    }

    /**
     * Estimates the serialized size of a candidate chunk including envelope overhead fields
     * that may be added later in the chunking flow.
     */
    private static int estimateChunkSerializedSize(
            OrchestratorResponse.Builder chunk,
            int chunkIndex,
            boolean hasTraceContext,
            OrchestrationTraceContext traceContext) {
        OrchestratorResponse.Builder estimate = chunk.clone();

        // Include potential overhead fields to avoid under-estimating chunk size.
        estimate.setIsPartial(true);
        estimate.setChunkIndex(Int32Value.of(chunkIndex));

        if (chunkIndex == 0) {
            if (hasTraceContext) {
                estimate.setOrchestrationTraceContext(traceContext);
            }
        } else {
            estimate.setNumEventsProcessed(Int32Value.of(0));
        }

        return estimate.build().getSerializedSize();
    }

    /**
     * Computes the protobuf overhead for one repeated length-delimited field entry:
     * 1 byte for the field tag (field numbers 1–15) plus the varint-encoded length.
     */
    private static int protobufTagVarintOverhead(int messageSize) {
        // tag byte + varint length bytes
        return 1 + varintSize(messageSize);
    }

    private static int varintSize(int value) {
        if (value < 0) return 5;
        if (value < (1 << 7)) return 1;
        if (value < (1 << 14)) return 2;
        if (value < (1 << 21)) return 3;
        if (value < (1 << 28)) return 4;
        return 5;
    }

    static WorkItemFilters toProtoWorkItemFilters(WorkItemFilter filter) {
        WorkItemFilters.Builder builder = WorkItemFilters.newBuilder();
        for (WorkItemFilter.OrchestrationFilter orch : filter.getOrchestrations()) {
            com.microsoft.durabletask.implementation.protobuf.OrchestratorService.OrchestrationFilter.Builder orchBuilder =
                    com.microsoft.durabletask.implementation.protobuf.OrchestratorService.OrchestrationFilter.newBuilder()
                            .setName(orch.getName());
            orchBuilder.addAllVersions(orch.getVersions());
            builder.addOrchestrations(orchBuilder.build());
        }
        for (WorkItemFilter.ActivityFilter activity : filter.getActivities()) {
            com.microsoft.durabletask.implementation.protobuf.OrchestratorService.ActivityFilter.Builder actBuilder =
                    com.microsoft.durabletask.implementation.protobuf.OrchestratorService.ActivityFilter.newBuilder()
                            .setName(activity.getName());
            actBuilder.addAllVersions(activity.getVersions());
            builder.addActivities(actBuilder.build());
        }
        return builder.build();
    }
}
