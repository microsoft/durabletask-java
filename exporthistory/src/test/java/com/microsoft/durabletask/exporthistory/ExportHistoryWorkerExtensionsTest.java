// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask.exporthistory;

import com.azure.core.credential.TokenCredential;
import com.microsoft.durabletask.DurableTaskClient;
import com.microsoft.durabletask.DurableTaskGrpcWorkerBuilder;
import com.microsoft.durabletask.EntityInstanceId;
import com.microsoft.durabletask.JacksonDataConverter;
import com.microsoft.durabletask.TaskEntityContext;
import com.microsoft.durabletask.TaskEntityFactory;
import com.microsoft.durabletask.TaskEntityOperation;
import com.microsoft.durabletask.TaskEntityState;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Field;
import java.net.URI;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Unit tests for {@link ExportHistoryWorkerExtensions}. */
class ExportHistoryWorkerExtensionsTest {

    private static final EntityInstanceId JOB_ID = new EntityInstanceId(ExportJob.NAME, "job-1");

    @ParameterizedTest
    @CsvSource({"history, orders%2F.%2e/2026", "history%5C%2E, orders/2026/"})
    void registeredWorkerRejectsLegacyRequestBeforeSavingOrSignalling(String container, String prefix)
            throws Exception {
        ExportHistoryStorageOptions storage = new ExportHistoryStorageOptions().setRejectRelativePathSegments(true);
        TaskEntityFactory factory = registeredFactory(storage);
        storage.setRejectRelativePathSegments(false);
        ExportJob job = assertInstanceOf(ExportJob.class, factory.create());
        TaskEntityOperation create = legacyCreate(container, prefix);

        assertThrows(IllegalArgumentException.class, () -> job.run(create));

        assertEquals(ExportJobStatus.PENDING, job.get().getStatus());
        assertNull(job.get().getConfig());
        verify(create.getState(), never()).setState(any());
        verifyNoInteractions(create.getContext());
    }

    @ParameterizedTest
    @CsvSource({", legacy/../", "false, legacy/../", "true, orders/2026/v1.2/.folder/"})
    void registeredWorkerAcceptsCompatibleLegacyRequests(Boolean reject, String prefix) throws Exception {
        ExportHistoryStorageOptions storage = new ExportHistoryStorageOptions().setContainerName("default");
        if (reject != null) {
            storage.setRejectRelativePathSegments(reject);
        }
        ExportJob job = assertInstanceOf(ExportJob.class, registeredFactory(storage).create());
        TaskEntityOperation create = legacyCreate("per-job", prefix);

        job.run(create);

        assertEquals(ExportJobStatus.ACTIVE, job.get().getStatus());
        assertEquals("per-job", job.get().getConfig().getDestination().getContainer());
        assertEquals(prefix, job.get().getConfig().getDestination().getPrefix());
        verify(create.getState()).setState(job.get());
        verify(create.getContext()).signalEntity(JOB_ID, ExportJobTransitions.OP_RUN);
    }

    private static TaskEntityOperation legacyCreate(String container, String prefix) {
        JacksonDataConverter converter = new JacksonDataConverter();
        String input = converter.serialize(Map.of(
                "jobId", JOB_ID.getKey(), "mode", "CONTINUOUS", "completedTimeFrom", "2026-01-01T00:00:00Z",
                "destination", Map.of("container", container, "prefix", prefix)));
        TaskEntityContext context = mock(TaskEntityContext.class);
        when(context.getId()).thenReturn(JOB_ID);
        TaskEntityOperation operation = mock(TaskEntityOperation.class);
        when(operation.getName()).thenReturn(ExportJobTransitions.OP_CREATE);
        when(operation.getContext()).thenReturn(context);
        when(operation.getState()).thenReturn(mock(TaskEntityState.class));
        when(operation.getInput(ExportJobCreationOptions.class))
                .thenReturn(converter.deserialize(input, ExportJobCreationOptions.class));
        return operation;
    }

    private static TaskEntityFactory registeredFactory(ExportHistoryStorageOptions storage) throws Exception {
        DurableTaskGrpcWorkerBuilder builder = new DurableTaskGrpcWorkerBuilder();
        storage.setAccountUri(URI.create("https://example.blob.core.windows.net"))
                .setCredential(mock(TokenCredential.class));
        ExportHistoryWorkerExtensions.useExportHistory(builder, storage, mock(DurableTaskClient.class));

        Field factoriesField = DurableTaskGrpcWorkerBuilder.class.getDeclaredField("entityFactories");
        factoriesField.setAccessible(true);
        Map<?, ?> factories = (Map<?, ?>) factoriesField.get(builder);
        return assertInstanceOf(TaskEntityFactory.class, factories.get(JOB_ID.getName()));
    }
}