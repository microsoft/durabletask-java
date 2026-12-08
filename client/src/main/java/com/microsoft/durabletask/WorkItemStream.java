// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask;

import com.microsoft.durabletask.implementation.protobuf.OrchestratorService.GetWorkItemsRequest;
import com.microsoft.durabletask.implementation.protobuf.OrchestratorService.WorkItem;
import com.microsoft.durabletask.implementation.protobuf.TaskHubSidecarServiceGrpc.TaskHubSidecarServiceBlockingStub;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.Iterator;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Recovery state belongs to one GetWorkItems RPC, never to the shared channel or a replacement stream. */
final class WorkItemStream implements AutoCloseable {
    private static final Logger logger = Logger.getLogger(DurableTaskGrpcWorker.class.getPackage().getName());
    private final Context.CancellableContext readContext;
    private final Duration drainTimeout;
    private final AtomicInteger pending;
    private final CountDownLatch drained;
    private volatile boolean draining;
    private volatile boolean settled;
    private boolean acceptingRecovery = true;
    private Timer deadline;

    WorkItemStream(boolean enableRecovery, Duration drainTimeout) {
        this.readContext = enableRecovery ? Context.current().withCancellation() : null;
        this.drainTimeout = drainTimeout;
        // Count the reader until it hands off its last delivery. Disabled workers need no accounting.
        this.pending = enableRecovery ? new AtomicInteger(1) : null;
        this.drained = enableRecovery ? new CountDownLatch(1) : null;
    }

    Iterator<WorkItem> open(TaskHubSidecarServiceBlockingStub client, GetWorkItemsRequest request) {
        if (this.readContext == null) {
            return client.getWorkItems(request);
        }
        // Only the streaming call inherits cancellation, not inline handlers or their settlement RPCs.
        Context previous = this.readContext.attach();
        try {
            return client.getWorkItems(request);
        } finally {
            this.readContext.detach(previous);
        }
    }

    boolean isDraining() {
        return this.readContext != null && this.draining;
    }

    long nextSettlementBackoffSeconds(long previous) {
        // A ping proves that the read path works, not that deliveries can be settled.
        long backoff = this.settled ? 0 : previous;
        return this.draining ? Math.max(1, Math.min(30, 2 * backoff)) : backoff;
    }

    void completeInline(String instanceId, Runnable complete, Runnable abandon) {
        try {
            complete.run();
            recordSettlement();
        } catch (RuntimeException e) {
            if (this.readContext == null && e instanceof StatusRuntimeException) {
                throw e; // Preserve the generic worker's transport-error retry path.
            }
            logger.log(Level.WARNING, "Failed to complete work for '" + instanceId + "'. Abandoning work item.", e);
            abandon(instanceId, abandon);
        }
    }

    void submitEntity(ExecutorService executor, String instanceId, Runnable processAndComplete, Runnable abandon) {
        if (this.pending != null) {
            this.pending.incrementAndGet();
        }
        executor.submit(() -> {
            try {
                processAndComplete.run();
                recordSettlement();
            } catch (RuntimeException e) {
                logger.log(Level.WARNING, "Failed to process entity batch for '" + instanceId + "'. Abandoning work item.", e);
                abandon(instanceId, abandon);
            } finally {
                finishDelivery();
            }
        });
    }

    void abandon(String instanceId, Runnable abandon) {
        try {
            abandon.run();
            recordSettlement();
        } catch (RuntimeException e) {
            if (this.readContext != null && e instanceof StatusRuntimeException
                    && ((StatusRuntimeException) e).getStatus().getCode() == Status.Code.NOT_FOUND) {
                logger.log(Level.FINE, "Worker no longer owns the delivery for {0}.", instanceId);
                return;
            }
            logger.log(Level.WARNING, "Could not confirm abandonment for '" + instanceId + "'.", e);
            if (this.readContext == null) {
                throw e;
            }
            requestReconnect();
        }
    }

    private synchronized void requestReconnect() {
        if (this.draining || !this.acceptingRecovery) {
            return;
        }
        this.draining = true;
        this.deadline = new Timer("durabletask-stream-drain", true);
        this.deadline.schedule(new TimerTask() {
            @Override
            public void run() {
                deadline.cancel();
                logger.warning("Work-item stream drain timed out; releasing outstanding deliveries.");
                // A read or an inline handler may still be blocked on the dispatch thread.
                readContext.cancel(null);
                drained.countDown();
            }
        }, this.drainTimeout.toMillis());
    }

    void finishDispatching() throws InterruptedException {
        if (this.readContext == null) {
            return;
        }
        synchronized (this) {
            // If the transport ended first, a late failure must not initiate recovery for it.
            this.acceptingRecovery = false;
        }
        finishDelivery();
        if (isDraining()) {
            this.drained.await();
        }
    }

    private void finishDelivery() {
        if (this.pending != null && this.pending.decrementAndGet() == 0) {
            this.drained.countDown();
        }
    }

    private void recordSettlement() {
        if (this.readContext != null && !this.settled) {
            this.settled = true;
        }
    }

    @Override
    public synchronized void close() {
        this.acceptingRecovery = false;
        if (this.deadline != null) {
            this.deadline.cancel();
        }
        if (this.readContext != null) {
            this.readContext.cancel(null);
            this.drained.countDown();
        }
    }
}
