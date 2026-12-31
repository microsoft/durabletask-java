// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
package com.microsoft.durabletask.exporthistory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Computes export blob names and paths. The blob name is a lowercase-hex SHA-256 hash of
 * {@code "<completedTimestamp>|<instanceId>"} plus the format-specific extension. The timestamp is rendered with a
 * fixed round-trip format ({@code yyyy-MM-ddTHH:mm:ss.fffffff+00:00}) so blob names are stable and idempotent under
 * retry.
 */
final class ExportBlobNaming {

    // Date-time portion of the timestamp format; the fractional seconds and offset are appended manually.
    private static final DateTimeFormatter TIMESTAMP_DATE_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

    // Match one level of URI escaping for dots and separators without decoding or rewriting blob names.
    private static final String SEPARATOR = "[/\\\\]|%2f|%5c";
    private static final Pattern RELATIVE_PATH_SEGMENT = Pattern.compile(
            "(?:^|" + SEPARATOR + ")(?:\\.|%2e){1,2}(?:" + SEPARATOR + "|\\z)",
            Pattern.CASE_INSENSITIVE);

    private ExportBlobNaming() {
    }

    static boolean hasRelativePathSegment(String container, String prefixOrPath) {
        return (container != null && RELATIVE_PATH_SEGMENT.matcher(container).find())
                || (prefixOrPath != null && RELATIVE_PATH_SEGMENT.matcher(prefixOrPath).find());
    }

    /**
     * Builds the blob file name (without any prefix) for an instance export.
     *
     * @param completedTimestamp the instance completion time
     * @param instanceId         the instance ID
     * @param format             the export format
     * @return the blob file name, e.g. {@code "<hex>.jsonl.gz"}
     */
    static String blobFileName(Instant completedTimestamp, String instanceId, ExportFormat format) {
        String hashInput = formatTimestamp(completedTimestamp) + "|" + instanceId;
        return sha256Hex(hashInput) + "." + HistoryEventSerializer.fileExtension(format);
    }

    /**
     * Formats an instant as {@code yyyy-MM-ddTHH:mm:ss.fffffff+00:00} (seven fractional digits, explicit UTC
     * offset). The instant is treated as UTC.
     * <p>
     * Preserves sub-millisecond precision up to 100-nanosecond ticks, matching the reference export format.
     *
     * @param instant the timestamp (treated as UTC)
     * @return the formatted timestamp string
     */
    static String formatTimestamp(Instant instant) {
        OffsetDateTime utc = instant.atOffset(ZoneOffset.UTC);
        long ticks = utc.getNano() / 100L;
        return TIMESTAMP_DATE_TIME.format(utc) + "." + String.format(Locale.ROOT, "%07d", ticks) + "+00:00";
    }

    /**
     * Combines an optional prefix with a blob file name.
     *
     * @param prefix   the blob path prefix, or {@code null}/empty for none
     * @param fileName the blob file name
     * @return the full blob path
     */
    static String blobPath(String prefix, String fileName) {
        if (prefix == null || prefix.isEmpty()) {
            return fileName;
        }
        return trimTrailingSlashes(prefix) + "/" + fileName;
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(hashBytes.length * 2);
            for (byte b : hashBytes) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is guaranteed to be available on every JVM.
            throw new IllegalStateException("SHA-256 algorithm not available.", e);
        }
    }

    private static String trimTrailingSlashes(String value) {
        int end = value.length();
        while (end > 0 && value.charAt(end - 1) == '/') {
            end--;
        }
        return value.substring(0, end);
    }
}
