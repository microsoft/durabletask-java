// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.durabletask.azuremanaged;

import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenRequestContext;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Deadline;
import io.grpc.Status;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.concurrent.TimeUnit;

/**
 * Caches access tokens for Azure authentication.
 * This class is used by both client and worker components to authenticate with Azure-managed Durable Task Scheduler.
 */
public final class AccessTokenCache {
    private final TokenCredential credential;
    private final TokenRequestContext context;
    private final Duration margin;
    private volatile AccessToken cachedToken;

    /**
     * Creates a new instance of the AccessTokenCache.
     * 
     * @param credential The token credential to use for obtaining tokens.
     * @param context The token request context specifying the scopes.
     * @param margin The time margin before token expiration to refresh the token.
     */
    public AccessTokenCache(TokenCredential credential, TokenRequestContext context, Duration margin) {
        this.credential = credential;
        this.context = context;
        this.margin = margin;
    }

    /**
     * Gets a valid access token, refreshing it if necessary.
     * 
     * @return A valid access token.
     */
    public AccessToken getToken() {
        return getToken(null);
    }

    AccessToken getToken(Deadline deadline) {
        AccessToken token = this.cachedToken;
        if (token != null && !token.getExpiresAt().isBefore(OffsetDateTime.now().plus(margin))) {
            return token;
        }

        if (deadline == null) {
            token = credential.getToken(context).block();
        } else {
            // Both starting a custom credential and cancelling its subscription can run blocking code.
            Mono<AccessToken> refresh = Mono.defer(() -> credential.getToken(context))
                    .subscribeOn(Schedulers.boundedElastic())
                    .cancelOn(Schedulers.boundedElastic());
            long remaining = deadline.timeRemaining(TimeUnit.NANOSECONDS);
            Status timeout = Status.DEADLINE_EXCEEDED.withDescription("Timed out acquiring the Scheduler access token");
            if (remaining <= 0) {
                throw timeout.asRuntimeException();
            }
            Context rpcContext = Context.current();
            Mono<AccessToken> cancellation = Mono.create(sink -> {
                Context.CancellationListener listener = ctx ->
                        sink.error(Contexts.statusFromCancelled(ctx).asRuntimeException());
                rpcContext.addListener(listener, Runnable::run);
                sink.onDispose(() -> rpcContext.removeListener(listener));
            });
            token = Mono.firstWithSignal(cancellation, refresh)
                    .timeout(Duration.ofNanos(remaining), Mono.error(timeout.asRuntimeException())).block();
        }
        this.cachedToken = token;
        return token;
    }
} 