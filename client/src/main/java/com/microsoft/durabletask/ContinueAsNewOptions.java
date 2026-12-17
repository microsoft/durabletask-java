// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask;

import javax.annotation.Nullable;

/**
 * Options for restarting an orchestration with {@link TaskOrchestrationContext#continueAsNew(ContinueAsNewOptions)}.
 */
public final class ContinueAsNewOptions {
    private Object newInput;
    private boolean preserveUnprocessedEvents = true;
    private String newVersion;

    /**
     * Creates options that preserve unprocessed events, with null input and no version override.
     */
    public ContinueAsNewOptions() {
    }

    /**
     * Sets the input for the next execution.
     *
     * @param newInput the input to serialise, or {@code null} for no input
     * @return this options object for chaining
     */
    public ContinueAsNewOptions setNewInput(@Nullable Object newInput) {
        this.newInput = newInput;
        return this;
    }

    /**
     * Gets the input for the next execution.
     *
     * @return the new input, or {@code null} by default
     */
    @Nullable
    public Object getNewInput() {
        return this.newInput;
    }

    /**
     * Sets whether to carry unprocessed external events into the next execution.
     *
     * @param preserveUnprocessedEvents {@code true} to preserve events, {@code false} to discard them
     * @return this options object for chaining
     */
    public ContinueAsNewOptions setPreserveUnprocessedEvents(boolean preserveUnprocessedEvents) {
        this.preserveUnprocessedEvents = preserveUnprocessedEvents;
        return this;
    }

    /**
     * Gets whether unprocessed external events carry over to the next execution.
     *
     * @return {@code true} by default
     */
    public boolean isPreserveUnprocessedEvents() {
        return this.preserveUnprocessedEvents;
    }

    /**
     * Sets the orchestration version for the next execution. An empty string is sent as supplied.
     *
     * @param newVersion the new version, or {@code null} to omit the version override
     * @return this options object for chaining
     */
    public ContinueAsNewOptions setNewVersion(@Nullable String newVersion) {
        this.newVersion = newVersion;
        return this;
    }

    /**
     * Gets the version requested for the next execution.
     *
     * @return the new version, or {@code null} by default
     */
    @Nullable
    public String getNewVersion() {
        return this.newVersion;
    }
}
