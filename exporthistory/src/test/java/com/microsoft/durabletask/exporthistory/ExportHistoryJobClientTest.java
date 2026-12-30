// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask.exporthistory;

import com.microsoft.durabletask.DurableTaskClient;
import com.microsoft.durabletask.OrchestrationMetadata;
import com.microsoft.durabletask.OrchestrationRuntimeStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Unit tests for {@link ExportHistoryJobClient}. */
class ExportHistoryJobClientTest {

    @ParameterizedTest
    @CsvSource({
            "job, orders/../, ,",
            "job, orders/, , .%2e%2Farchive",
            "job, orders/, other%5C%2E, archive/",
            "job/./archive, , ,"
    })
    void create_rejectsRelativeSegmentsInResolvedDestinationBeforeScheduling(
            String jobId, String storagePrefix, String container, String prefix) {
        DurableTaskClient client = mock(DurableTaskClient.class);
        ExportHistoryStorageOptions storage = new ExportHistoryStorageOptions()
                .setContainerName("history").setPrefix(storagePrefix).setRejectRelativePathSegments(true);
        ExportDestination destination = new ExportDestination(container);
        destination.setPrefix(prefix);
        ExportJobCreationOptions options = new ExportJobCreationOptions(jobId)
                .setMode(ExportMode.CONTINUOUS).setDestination(destination);

        assertThrows(ExportJobClientValidationException.class,
                () -> new ExportHistoryJobClient(client, jobId, storage).create(options));
        verifyNoInteractions(client);
    }

    @ParameterizedTest
    @CsvSource({
            ", legacy/../, legacy/../",
            "false, legacy/../, legacy/../",
            "true, , continuous-job/",
            "true, '', ''",
            "true, orders/2026/v1.2/.folder/, orders/2026/v1.2/.folder/"
    })
    void create_preservesPerJobContainerAndResolvedPrefix(Boolean reject, String prefix, String expectedPrefix)
            throws TimeoutException {
        ExportHistoryStorageOptions storage = new ExportHistoryStorageOptions().setContainerName("default");
        if (reject != null) {
            storage.setRejectRelativePathSegments(reject);
        }
        ExportDestination destination = new ExportDestination("per-job");
        destination.setPrefix(prefix);
        DurableTaskClient client = mock(DurableTaskClient.class);
        OrchestrationMetadata result = mock(OrchestrationMetadata.class);
        when(result.getRuntimeStatus()).thenReturn(OrchestrationRuntimeStatus.COMPLETED);
        ArgumentCaptor<ExportJobOperationRequest> request = ArgumentCaptor.forClass(ExportJobOperationRequest.class);
        when(client.scheduleNewOrchestrationInstance(eq(ExecuteExportJobOperationOrchestrator.NAME), request.capture()))
                .thenReturn("create");
        when(client.waitForInstanceCompletion(eq("create"), any(Duration.class), eq(true))).thenReturn(result);

        new ExportHistoryJobClient(client, "job", storage).create(new ExportJobCreationOptions("job")
                .setMode(ExportMode.CONTINUOUS).setDestination(destination));

        ExportDestination submitted = ((ExportJobCreationOptions) request.getValue().getInput()).getDestination();
        assertEquals("per-job", submitted.getContainer());
        assertEquals(expectedPrefix, submitted.getPrefix());
    }

    @Test
    void delete_terminatesWaitsForAndPurgesExportOrchestrator() throws TimeoutException {
        DurableTaskClient durableTaskClient = mock(DurableTaskClient.class);
        OrchestrationMetadata deleteOperation = mock(OrchestrationMetadata.class);
        OrchestrationMetadata exportOrchestrator = mock(OrchestrationMetadata.class);
        String operationInstanceId = "delete-operation";
        String exportOrchestratorInstanceId = ExportHistoryConstants.getOrchestratorInstanceId("job-1");

        when(durableTaskClient.scheduleNewOrchestrationInstance(
                eq(ExecuteExportJobOperationOrchestrator.NAME), any(ExportJobOperationRequest.class)))
                .thenReturn(operationInstanceId);
        when(durableTaskClient.waitForInstanceCompletion(
                eq(operationInstanceId), any(Duration.class), eq(true)))
                .thenReturn(deleteOperation);
        when(deleteOperation.getRuntimeStatus()).thenReturn(OrchestrationRuntimeStatus.COMPLETED);
        when(durableTaskClient.waitForInstanceCompletion(
                eq(exportOrchestratorInstanceId), any(Duration.class), eq(false)))
                .thenReturn(exportOrchestrator);

        ExportHistoryJobClient client = new ExportHistoryJobClient(
                durableTaskClient, "job-1", new ExportHistoryStorageOptions());
        client.delete();

        InOrder calls = inOrder(durableTaskClient);
        calls.verify(durableTaskClient).scheduleNewOrchestrationInstance(
                eq(ExecuteExportJobOperationOrchestrator.NAME), any(ExportJobOperationRequest.class));
        calls.verify(durableTaskClient).waitForInstanceCompletion(
                eq(operationInstanceId), any(Duration.class), eq(true));
        calls.verify(durableTaskClient).terminate(exportOrchestratorInstanceId, "Export job deleted");
        calls.verify(durableTaskClient).waitForInstanceCompletion(
                eq(exportOrchestratorInstanceId), any(Duration.class), eq(false));
        calls.verify(durableTaskClient).purgeInstance(exportOrchestratorInstanceId);
    }

    @Test
    void delete_failedEntityOperationIsSurfacedWithoutCleaningUpRunner() throws TimeoutException {
        DurableTaskClient durableTaskClient = mock(DurableTaskClient.class);
        OrchestrationMetadata deleteOperation = mock(OrchestrationMetadata.class);
        String operationInstanceId = "delete-operation";
        String exportOrchestratorInstanceId = ExportHistoryConstants.getOrchestratorInstanceId("job-1");

        when(durableTaskClient.scheduleNewOrchestrationInstance(
                eq(ExecuteExportJobOperationOrchestrator.NAME), any(ExportJobOperationRequest.class)))
                .thenReturn(operationInstanceId);
        when(durableTaskClient.waitForInstanceCompletion(
                eq(operationInstanceId), any(Duration.class), eq(true)))
                .thenReturn(deleteOperation);
        when(deleteOperation.getRuntimeStatus()).thenReturn(OrchestrationRuntimeStatus.FAILED);

        ExportHistoryJobClient client = new ExportHistoryJobClient(
                durableTaskClient, "job-1", new ExportHistoryStorageOptions());

        assertThrows(ExportJobClientValidationException.class, client::delete);
        verify(durableTaskClient, never()).terminate(eq(exportOrchestratorInstanceId), any());
        verify(durableTaskClient, never()).purgeInstance(exportOrchestratorInstanceId);
    }
}