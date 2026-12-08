// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask;

import com.google.protobuf.StringValue;
import com.microsoft.durabletask.implementation.protobuf.OrchestratorService.*;
import com.microsoft.durabletask.implementation.protobuf.TaskHubSidecarServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.Iterator;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

class WorkItemStreamRecoveryTest {
    private static final WorkItem PING = WorkItem.newBuilder().setHealthPing(HealthPing.getDefaultInstance()).build();
    private final Sidecar sidecar = new Sidecar();
    private Server server;
    private ManagedChannel channel;
    private DurableTaskGrpcWorker worker;
    private Thread reader;

    @BeforeEach
    void setUp() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(sidecar).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (reader != null) {
            reader.interrupt();
        }
        channel.shutdownNow();
        server.shutdownNow();
        if (worker != null) {
            worker.close();
        }
        if (reader != null) {
            reader.join(5000);
            assertFalse(reader.isAlive());
        }
    }

    private Subscription startWorker(boolean recover) throws Exception {
        return startWorker(recover, new DurableTaskGrpcWorkerBuilder());
    }

    private Subscription startWorker(boolean recover, DurableTaskGrpcWorkerBuilder builder) throws Exception {
        builder.grpcChannel(channel);
        if (recover) {
            builder.setReconnectOnUnconfirmedAbandonment(true);
        }
        worker = builder.addEntity("counter", () -> op -> 1)
                .addOrchestration(new TaskOrchestrationFactory() {
                    @Override
                    public String getName() { return "hello"; }
                    @Override
                    public TaskOrchestration create() { return ctx -> ctx.complete("done"); }
                })
                .addActivity(new TaskActivityFactory() {
                    @Override
                    public String getName() { return "echo"; }
                    @Override
                    public TaskActivity create() { return ctx -> "done"; }
                }).build();
        reader = new Thread(worker::startAndBlock);
        reader.start();
        return take(sidecar.subscriptions);
    }

    @ParameterizedTest
    @EnumSource(value = WorkItem.RequestCase.class, names = {"ACTIVITYREQUEST", "ORCHESTRATORREQUEST", "ENTITYREQUEST", "ENTITYREQUESTV2"})
    void redeliversAfterDisconnectWithoutRestartingWorker(WorkItem.RequestCase type) throws Exception {
        Subscription original = startWorker(true);
        WorkItem.Builder delivery = WorkItem.newBuilder();
        switch (type) {
            case ACTIVITYREQUEST:
                delivery.setActivityRequest(ActivityRequest.newBuilder().setName("echo"));
                break;
            case ORCHESTRATORREQUEST:
                delivery.setOrchestratorRequest(OrchestratorRequest.newBuilder().setInstanceId("instance")
                        .addNewEvents(HistoryEvent.newBuilder().setOrchestratorStarted(OrchestratorStartedEvent.getDefaultInstance()))
                        .addNewEvents(HistoryEvent.newBuilder().setExecutionStarted(ExecutionStartedEvent.newBuilder()
                                .setName("hello").setOrchestrationInstance(OrchestrationInstance.newBuilder().setInstanceId("instance")))));
                break;
            case ENTITYREQUEST:
                delivery.setEntityRequest(EntityBatchRequest.newBuilder().setInstanceId("@counter@key"));
                break;
            case ENTITYREQUESTV2:
                delivery.setEntityRequestV2(EntityRequest.newBuilder().setInstanceId("@counter@key"));
                break;
            default:
                throw new AssertionError(type);
        }
        // Keep a different entity's completion RPC in flight while settlement fails.
        original.send(entity("in-flight"));
        StreamObserver<CompleteTaskResponse> pending = take(sidecar.heldCompletions);
        original.send(delivery.setCompletionToken("first").build());
        assertEquals("first", take(sidecar.abandoned));
        original.send(PING);
        assertFalse(original.cancelled.await(100, MILLISECONDS));
        Sidecar.reply(pending, CompleteTaskResponse.getDefaultInstance());

        // Health pings can still arrive on a stream whose settlement RPCs are unavailable.
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (!original.cancelled.await(10, MILLISECONDS) && System.nanoTime() < deadline) {
            original.send(PING);
        }
        assertEquals(0, original.cancelled.getCount(), "The backend must see cancellation, not just another poll");
        Subscription replacement = take(sidecar.subscriptions);
        replacement.send(delivery.setCompletionToken("redelivered").build());
        assertEquals("redelivered", take(sidecar.completed));
        if (type == WorkItem.RequestCase.ACTIVITYREQUEST) {
            assertEquals("\"done\"", take(sidecar.activityResults));
        }
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"OK", "UNAVAILABLE"})
    void staysOnOriginalStreamAfterAbandonOrWithoutOptIn(Status.Code abandonStatus) throws Exception {
        // UNAVAILABLE exercises the default generic backend; OK exercises Scheduler semantics.
        sidecar.abandonStatus = Status.fromCode(abandonStatus);
        Subscription original = startWorker(abandonStatus != Status.Code.UNAVAILABLE);
        // For OK the inline handler must finish abandonment before reading unrelated work.
        original.send(abandonStatus == Status.Code.UNAVAILABLE ? entity("first") : WorkItem.newBuilder()
                .setCompletionToken("first").setActivityRequest(ActivityRequest.newBuilder().setName("echo")).build());
        assertEquals("first", take(sidecar.abandoned));
        original.send(entity("unrelated"));
        assertEquals("unrelated", take(sidecar.completed));
        assertEquals(1, original.cancelled.getCount());
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"OK", "NOT_FOUND", "UNAVAILABLE"})
    void versionRejectionOnlyAbandonsAndRecoversIfUnconfirmed(Status.Code abandonStatus) throws Exception {
        sidecar.abandonStatus = Status.fromCode(abandonStatus);
        Subscription original = startWorker(true, new DurableTaskGrpcWorkerBuilder().useVersioning(
                new DurableTaskGrpcWorkerVersioningOptions("1.0", "1.0",
                        DurableTaskGrpcWorkerVersioningOptions.VersionMatchStrategy.STRICT,
                        DurableTaskGrpcWorkerVersioningOptions.VersionFailureStrategy.REJECT)));
        original.send(WorkItem.newBuilder().setCompletionToken("rejected")
                .setOrchestratorRequest(OrchestratorRequest.newBuilder().setInstanceId("instance")
                        .addNewEvents(HistoryEvent.newBuilder().setExecutionStarted(ExecutionStartedEvent.newBuilder()
                                .setName("hello").setVersion(StringValue.of("2.0"))))).build());
        assertEquals("rejected", take(sidecar.abandoned));
        Subscription next = original;
        if (abandonStatus != Status.Code.OK) {
            assertTrue(original.cancelled.await(5, SECONDS));
            next = take(sidecar.subscriptions);
        }
        next.send(entity("unrelated"));
        assertEquals("unrelated", take(sidecar.completed), "No orchestration completion should be sent for rejection");
    }

    @Test
    void rejectedActivityResultCanBeRedeliveredWithoutAReconnect() throws Exception {
        sidecar.rejectActivityResult = true;
        sidecar.abandonStatus = Status.OK;
        Subscription original = startWorker(true);
        WorkItem.Builder delivery = WorkItem.newBuilder().setActivityRequest(ActivityRequest.newBuilder()
                .setName("echo").setTaskId(17).setOrchestrationInstance(
                        OrchestrationInstance.newBuilder().setInstanceId("same-operation")));
        for (String token : new String[] {"delivery-1", "delivery-2"}) {
            original.send(delivery.setCompletionToken(token).build());
            assertEquals("\"done\"", take(sidecar.activityResults));
            assertEquals(token, take(sidecar.abandoned));
        }
        original.send(entity("unrelated"));
        assertEquals("unrelated", take(sidecar.completed));
        assertEquals(1, original.cancelled.getCount());
    }

    @Test
    void unansweredActivityAbandonmentDoesNotBlockPollingForever() throws Exception {
        sidecar.holdAbandonment = true;
        Subscription original = startWorker(true);
        WorkItem.Builder activity = WorkItem.newBuilder()
                .setActivityRequest(ActivityRequest.newBuilder().setName("echo"));
        original.send(activity.setCompletionToken("first").build());
        assertEquals("first", take(sidecar.abandoned));
        assertTrue(original.cancelled.await(15, SECONDS), "The unanswered RPC must not prevent stream recovery");
        Subscription replacement = take(sidecar.subscriptions);
        replacement.send(activity.setCompletionToken("redelivered").build());
        assertEquals("redelivered", take(sidecar.completed));
    }

    @Test
    void healthyShutdownLetsAnAcceptedEntitySettleButRefusesNewDeliveries() throws Exception {
        Subscription original = startWorker(true);
        original.send(entity("in-flight"));
        StreamObserver<CompleteTaskResponse> pending = take(sidecar.heldCompletions);
        Thread close = new Thread(worker::close);
        close.start();
        try {
            long limit = System.nanoTime() + SECONDS.toNanos(5);
            while (close.getState() != Thread.State.TIMED_WAITING && close.isAlive() && System.nanoTime() < limit) {
                MILLISECONDS.sleep(1);
            }
            assertEquals(Thread.State.TIMED_WAITING, close.getState(), "Worker should be in shutdown grace");
            original.send(entity("must-not-run"));
            assertFalse(original.cancelled.await(100, MILLISECONDS));
        } finally {
            Sidecar.reply(pending, CompleteTaskResponse.getDefaultInstance());
            close.join(5000);
        }
        assertFalse(close.isAlive());
        assertTrue(original.cancelled.await(5, SECONDS));
        reader.join(5000);
        assertFalse(reader.isAlive());
        assertTrue(sidecar.completed.isEmpty());
        assertFalse(channel.isShutdown());
    }

    @Test
    void workerShutdownEndsDrainWithoutClosingTheSharedChannel() throws Exception {
        try (DrainStarted drain = new DrainStarted()) {
            workerShutdownEndsDrain(drain);
        }
    }

    private void workerShutdownEndsDrain(DrainStarted drain) throws Exception {
        Subscription original = startWorker(true);
        original.send(entity("in-flight"));
        StreamObserver<CompleteTaskResponse> pending = take(sidecar.heldCompletions);
        original.send(WorkItem.newBuilder().setCompletionToken("first")
                .setActivityRequest(ActivityRequest.newBuilder().setName("echo")).build());
        assertEquals("first", take(sidecar.abandoned));
        assertTrue(drain.started.await(5, SECONDS));

        ExecutorService threads = Executors.newSingleThreadExecutor();
        try {
            Future<?> stop = threads.submit(worker::close);
            assertTrue(original.cancelled.await(5, SECONDS), "Shutdown must not wait for the drain deadline");
            reader.join(5000);
            assertFalse(reader.isAlive(), "Shutdown must wake the drain even while an entity is settling");
            assertFalse(channel.isShutdown());
            assertTrue(sidecar.subscriptions.isEmpty(), "Shutdown must not start a replacement stream");
            Sidecar.reply(pending, CompleteTaskResponse.getDefaultInstance());
            stop.get(5, SECONDS);
        } finally {
            threads.shutdownNow();
        }
    }

    @Test
    void transportEndsFirstAndLateSettlementFailureDoesNotCloseReplacement() throws Exception {
        Subscription original = startWorker(true);
        original.send(entity("in-flight"));
        StreamObserver<CompleteTaskResponse> pending = take(sidecar.heldCompletions);
        original.observer.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
        Subscription replacement = sidecar.subscriptions.poll(15, SECONDS);
        assertNotNull(replacement);
        pending.onError(Status.UNAVAILABLE.asRuntimeException());
        assertEquals("in-flight", take(sidecar.abandoned));
        replacement.send(PING);
        replacement.send(entity("unrelated"));
        assertEquals("unrelated", take(sidecar.completed));
        assertEquals(1, replacement.cancelled.getCount());
    }

    @Test
    void transportDeadlineDuringDrainDoesNotEndTheLocalWaitForHandlers() throws Exception {
        ExecutorService threads = Executors.newCachedThreadPool();
        try (WorkItemStream stream = new WorkItemStream(new AtomicInteger(), Duration.ofSeconds(30))) {
            TaskHubSidecarServiceGrpc.TaskHubSidecarServiceBlockingStub client = TaskHubSidecarServiceGrpc.newBlockingStub(channel);
            Iterator<WorkItem> reads = stream.open(client, GetWorkItemsRequest.getDefaultInstance());
            Subscription sub = take(sidecar.subscriptions);
            stream.submitEntity(threads, "held", () -> client.completeEntityTask(EntityBatchResult.newBuilder()
                    .setCompletionToken("in-flight").build()), () -> fail("Unexpected abandonment"));
            StreamObserver<CompleteTaskResponse> pending = take(sidecar.heldCompletions);
            stream.abandon("first", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            sub.observer.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
            assertEquals(Status.Code.DEADLINE_EXCEEDED,
                    assertThrows(StatusRuntimeException.class, reads::hasNext).getStatus().getCode());
            Future<?> drain = threads.submit(() -> { stream.finishDispatching(); return null; });
            assertThrows(TimeoutException.class, () -> drain.get(100, MILLISECONDS));
            Sidecar.reply(pending, CompleteTaskResponse.getDefaultInstance());
            drain.get(5, SECONDS);
        } finally {
            threads.shutdownNow();
        }
    }

    @Test
    void additionalFailuresDoNotExtendTheDeadlineWhileTheReaderIsPending() throws Exception {
        try (WorkItemStream stream = new WorkItemStream(new AtomicInteger(), Duration.ofMillis(250))) {
            stream.open(TaskHubSidecarServiceGrpc.newBlockingStub(channel), GetWorkItemsRequest.getDefaultInstance());
            Subscription subscription = take(sidecar.subscriptions);
            stream.abandon("instance", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            long limit = System.nanoTime() + SECONDS.toNanos(3);
            while (!subscription.cancelled.await(50, MILLISECONDS) && System.nanoTime() < limit) {
                stream.abandon("another", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            }
            assertEquals(0, subscription.cancelled.getCount());
        }
    }

    @Test
    void settlementDuringDrainResetsOnlyTheNextStreamsBackoff() throws Exception {
        AtomicInteger backoff = new AtomicInteger(4);
        try (WorkItemStream stream = new WorkItemStream(backoff, Duration.ofSeconds(30));
             WorkItemStream replacement = new WorkItemStream(backoff, Duration.ofSeconds(30))) {
            Iterator<WorkItem> reads = stream.open(TaskHubSidecarServiceGrpc.newBlockingStub(channel),
                    GetWorkItemsRequest.getDefaultInstance());
            take(sidecar.subscriptions).send(PING);
            assertEquals(PING, reads.next());
            stream.abandon("unconfirmed", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            assertEquals(8, stream.getReconnectWindowSeconds());
            stream.abandon("confirmed", () -> {});
            stream.abandon("another", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            stream.finishDispatching();
            assertEquals(8, stream.getReconnectWindowSeconds());
            replacement.abandon("redelivered", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            assertEquals(1, replacement.getReconnectWindowSeconds());
        }
    }

    @Test
    void lastFailureAllowsPendingReadToHandOffAnEntityBeforeDisconnect() throws Exception {
        try (DrainStarted drain = new DrainStarted()) {
            Subscription original = startWorker(true);
            original.send(entity("in-flight"));
            StreamObserver<CompleteTaskResponse> first = take(sidecar.heldCompletions);
            // Nothing can complete this read until the sidecar sends the next delivery.
            long limit = System.nanoTime() + SECONDS.toNanos(5);
            while (!inGrpcRead(reader) && System.nanoTime() < limit) {
                MILLISECONDS.sleep(1);
            }
            assertTrue(inGrpcRead(reader), "startAndBlock must already be inside the read");
            first.onError(Status.UNAVAILABLE.asRuntimeException());
            assertEquals("in-flight", take(sidecar.abandoned));
            assertTrue(drain.started.await(5, SECONDS));
            original.send(entity("pending-read"));
            StreamObserver<CompleteTaskResponse> last = take(sidecar.heldCompletions);
            assertFalse(original.cancelled.await(100, MILLISECONDS));
            Sidecar.reply(last, CompleteTaskResponse.getDefaultInstance());
            assertTrue(original.cancelled.await(5, SECONDS));
            take(sidecar.subscriptions).send(entity("after-reconnect"));
            assertEquals("after-reconnect", take(sidecar.completed));
        }
    }

    private static boolean inGrpcRead(Thread thread) {
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().startsWith("io.grpc.") && frame.getMethodName().equals("hasNext")) {
                return true;
            }
        }
        return false;
    }

    @Test
    void drainingDoesNotImposeAPhaserPartyLimitOnConcurrentDeliveries() throws Exception {
        int deliveries = 65_535; // A Phaser also needs a party for the reader, and would reject the last delivery.
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();
        try (WorkItemStream stream = new WorkItemStream(new AtomicInteger(), Duration.ofSeconds(30))) {
            executor.submit(() -> { release.await(); return null; });
            for (int i = 0; i < deliveries; i++) {
                stream.submitEntity(executor, "entity", completed::incrementAndGet, () -> fail("Unexpected abandonment"));
            }
            stream.abandon("original", () -> { throw Status.UNAVAILABLE.asRuntimeException(); });
            release.countDown();
            stream.finishDispatching();
            assertEquals(deliveries, completed.get());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private static WorkItem entity(String token) {
        return WorkItem.newBuilder().setCompletionToken(token)
                .setEntityRequest(EntityBatchRequest.newBuilder().setInstanceId("@counter@" + token)).build();
    }

    private static <T> T take(BlockingQueue<T> queue) throws InterruptedException {
        T value = queue.poll(5, SECONDS);
        assertNotNull(value, "Timed out waiting for the sidecar");
        return value;
    }

    private static final class DrainStarted extends Handler implements AutoCloseable {
        final CountDownLatch started = new CountDownLatch(1);
        final Logger logger = Logger.getLogger(DurableTaskGrpcWorker.class.getPackage().getName());

        DrainStarted() { logger.addHandler(this); }
        @Override public void publish(LogRecord record) {
            if ("Draining the work-item stream after unconfirmed abandonment.".equals(record.getMessage())) {
                started.countDown();
            }
        }
        @Override public void close() { logger.removeHandler(this); }
        @Override public void flush() {}
    }

    private static final class Subscription {
        final CountDownLatch cancelled = new CountDownLatch(1);
        final StreamObserver<WorkItem> observer;

        Subscription(StreamObserver<WorkItem> observer) {
            this.observer = observer;
            ((ServerCallStreamObserver<WorkItem>) observer).setOnCancelHandler(cancelled::countDown);
        }

        void send(WorkItem workItem) {
            observer.onNext(workItem);
        }
    }

    private static final class Sidecar extends TaskHubSidecarServiceGrpc.TaskHubSidecarServiceImplBase {
        final BlockingQueue<Subscription> subscriptions = new LinkedBlockingQueue<>();
        final BlockingQueue<String> abandoned = new LinkedBlockingQueue<>();
        final BlockingQueue<String> completed = new LinkedBlockingQueue<>();
        final BlockingQueue<String> activityResults = new LinkedBlockingQueue<>();
        final BlockingQueue<StreamObserver<CompleteTaskResponse>> heldCompletions = new LinkedBlockingQueue<>();
        Status abandonStatus = Status.UNAVAILABLE;
        boolean holdAbandonment;
        boolean rejectActivityResult;

        @Override
        public void getWorkItems(GetWorkItemsRequest request, StreamObserver<WorkItem> observer) {
            subscriptions.add(new Subscription(observer));
        }

        @Override
        public void completeActivityTask(ActivityResponse request, StreamObserver<CompleteTaskResponse> observer) {
            if (!request.getCompletionToken().equals("first")) {
                activityResults.add(request.getResult().getValue());
            }
            if (rejectActivityResult) {
                observer.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
            } else {
                complete(request.getCompletionToken(), observer);
            }
        }

        @Override
        public void completeEntityTask(EntityBatchResult request, StreamObserver<CompleteTaskResponse> observer) {
            complete(request.getCompletionToken(), observer);
        }

        @Override
        public void completeOrchestratorTask(OrchestratorResponse request, StreamObserver<CompleteTaskResponse> observer) {
            complete(request.getCompletionToken(), observer);
        }

        private void complete(String token, StreamObserver<CompleteTaskResponse> observer) {
            if (token.equals("first")) {
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
            } else if (token.equals("in-flight") || token.equals("pending-read")) {
                heldCompletions.add(observer);
            } else {
                reply(observer, CompleteTaskResponse.getDefaultInstance());
                completed.add(token);
            }
        }

        @Override
        public void abandonTaskActivityWorkItem(AbandonActivityTaskRequest request, StreamObserver<AbandonActivityTaskResponse> observer) {
            abandon(request.getCompletionToken(), observer, AbandonActivityTaskResponse.getDefaultInstance());
        }

        @Override
        public void abandonTaskEntityWorkItem(AbandonEntityTaskRequest request, StreamObserver<AbandonEntityTaskResponse> observer) {
            abandon(request.getCompletionToken(), observer, AbandonEntityTaskResponse.getDefaultInstance());
        }

        @Override
        public void abandonTaskOrchestratorWorkItem(AbandonOrchestrationTaskRequest request, StreamObserver<AbandonOrchestrationTaskResponse> observer) {
            abandon(request.getCompletionToken(), observer, AbandonOrchestrationTaskResponse.getDefaultInstance());
        }

        private <T> void abandon(String token, StreamObserver<T> observer, T response) {
            if (holdAbandonment) {
                abandoned.add(token);
                return;
            }
            if (abandonStatus.isOk()) {
                reply(observer, response);
            } else {
                observer.onError(abandonStatus.asRuntimeException());
            }
            abandoned.add(token);
        }

        static <T> void reply(StreamObserver<T> observer, T response) {
            observer.onNext(response);
            observer.onCompleted();
        }
    }
}
