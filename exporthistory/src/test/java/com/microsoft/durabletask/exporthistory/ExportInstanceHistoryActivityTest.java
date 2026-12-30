// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask.exporthistory;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.microsoft.durabletask.DurableTaskClient;
import com.microsoft.durabletask.JacksonDataConverter;
import com.microsoft.durabletask.OrchestrationMetadata;
import com.microsoft.durabletask.TaskActivityContext;
import com.microsoft.durabletask.history.GenericEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

class ExportInstanceHistoryActivityTest {

    private static final String FILE_NAME = "8d8ce6e13a2dbef356275361521d0c3da44b809a81474169cd41732e82ecd2e4.jsonl.gz";

    private static DurableTaskClient completedInstanceClient() {
        Instant timestamp = Instant.parse("2026-09-15T12:34:56.1234567Z");
        DurableTaskClient client = mock(DurableTaskClient.class);
        OrchestrationMetadata metadata = mock(OrchestrationMetadata.class);
        when(metadata.isInstanceFound()).thenReturn(true);
        when(metadata.isCompleted()).thenReturn(true);
        when(metadata.getLastUpdatedAt()).thenReturn(timestamp);
        when(client.getInstanceMetadata("instance-1", false)).thenReturn(metadata);
        when(client.getOrchestrationHistory("instance-1")).thenReturn(
                Collections.singletonList(new GenericEvent(1, timestamp, "payload")));
        return client;
    }

    @Test
    void exportPreservesPrecisionInBodyAndBlobName() {
        DurableTaskClient client = completedInstanceClient();
        BlobExportWriter writer = mock(BlobExportWriter.class);
        ExportDestination destination = new ExportDestination("history");
        destination.setPrefix("exports/");
        ExportFormat format = new ExportFormat(ExportFormatKind.JSONL, "1.0");
        TaskActivityContext context = mock(TaskActivityContext.class);
        when(context.getInput(ExportRequest.class)).thenReturn(
                new ExportRequest("instance-1", destination, format));

        ExportResult result = (ExportResult) new ExportInstanceHistoryActivity(client, writer).run(context);

        assertTrue(result.isSuccess());
        verify(writer).upload(
                "history",
                "exports/" + FILE_NAME,
                "{\"eventType\":\"GenericEvent\",\"data\":\"payload\",\"eventId\":1,"
                        + "\"isPlayed\":false,\"timestamp\":\"2026-09-15T12:34:56.1234567Z\"}\n",
                format,
                "instance-1");
    }

    @ParameterizedTest
    @CsvSource({
            "., orders",
            "history%2F%2e%2E, orders",
            "history, ..",
            "history, orders/./2026/",
            "history, orders\\..\\2026",
            "history, orders%2f.%2E%5C2026",
            "history, orders%5c%2e%2F2026"
    })
    void workerRejectsQueuedRelativeSegmentsBeforeAnyStorageCall(String container, String prefix) {
        BlobServiceClient service = mock(BlobServiceClient.class);
        ExportHistoryStorageOptions storage = new ExportHistoryStorageOptions().setRejectRelativePathSegments(true);

        ExportResult result = exportQueuedRequest(service, storage, container, prefix);

        assertFalse(result.isSuccess());
        assertTrue(result.getError().contains("path segments"));
        verifyNoInteractions(service);
    }

    @ParameterizedTest
    @CsvSource({
            ", legacy/../, legacy/../",
            "false, legacy/../, legacy/../",
            "true, , ''",
            "true, '', ''",
            "true, orders/2026///, orders/2026/",
            "true, v1.2/.folder/..., v1.2/.folder/.../",
            "true, 100%+/%2Ename/%252e%252e/, 100%+/%2Ename/%252e%252e/"
    })
    void workerPreservesQueuedBlobNames(Boolean reject, String prefix, String expectedPrefix) {
        ExportHistoryStorageOptions storage = new ExportHistoryStorageOptions().setContainerName("default");
        if (reject != null) {
            storage.setRejectRelativePathSegments(reject);
        }
        BlobServiceClient service = mock(BlobServiceClient.class);
        BlobContainerClient container = mock(BlobContainerClient.class);
        when(service.getBlobContainerClient("per-job")).thenReturn(container);
        when(container.getBlobClient(expectedPrefix + FILE_NAME)).thenReturn(mock(BlobClient.class));

        ExportResult result = exportQueuedRequest(service, storage, "per-job", prefix);

        assertTrue(result.isSuccess(), result.getError());
        assertEquals(expectedPrefix + FILE_NAME, result.getBlobName());
        verify(container).createIfNotExists();
    }

    private static ExportResult exportQueuedRequest(
            BlobServiceClient service, ExportHistoryStorageOptions storage, String container, String prefix) {
        ExportDestination destination = new ExportDestination(container);
        destination.setPrefix(prefix);
        JacksonDataConverter converter = new JacksonDataConverter();
        String queued = converter.serialize(new ExportRequest("instance-1", destination, ExportFormat.getDefault()));
        TaskActivityContext context = mock(TaskActivityContext.class);
        when(context.getInput(ExportRequest.class)).thenReturn(converter.deserialize(queued, ExportRequest.class));
        BlobExportWriter writer = new BlobExportWriter(service, storage);
        return (ExportResult) new ExportInstanceHistoryActivity(completedInstanceClient(), writer).run(context);
    }
}
