package com.qqmu.jync.service.kafka;

import com.qqmu.jync.service.cdc.CdcTableBinding;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;

import lombok.extern.slf4j.Slf4j;

/**
 * Per-consumer retry/skip state, keyed by processing stage and broker position. Identical
 * payloads at distinct offsets must never share a retry budget.
 */
@Slf4j
final class MqSourcePoisonState {

    // Lost assignments or purged records may never be redelivered. Evicting an old entry
    // only gives that record a fresh retry budget; it never acknowledges an unseen message.
    static final int MAX_TRACKED_FAILURES = 8192;
    private long recordRetries;
    private final Map<String, Integer> attempts = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Integer> eldest) {
            return size() > MAX_TRACKED_FAILURES;
        }
    };

    boolean isSkipped(String key) {
        return attempts.getOrDefault(key, 0) >= MqSourceBatch.POISON_SKIP_AFTER;
    }

    int incrementAttempts(String key) {
        int count = attempts.merge(key, 1, Integer::sum);
        if (count < MqSourceBatch.POISON_SKIP_AFTER) {
            recordRetries++;
        }
        return count;
    }

    /**
     * Counts only failures that abort a delivery for a bounded, per-record retry.
     * Quarantining a row continues the batch, so a subsequent outage must still count.
     */
    long recordRetries() {
        return recordRetries;
    }

    /** A different partition or queue can succeed while another is still retrying. */
    <T> void acknowledge(Iterable<T> delivered, Function<T, String> positionOf) {
        if (attempts.isEmpty()) {
            return;
        }
        for (T record : delivered) {
            String position = positionOf.apply(record);
            attempts.remove("decode:" + position);
            attempts.remove("norm:" + position);
            attempts.remove("apply:" + position);
            if (attempts.isEmpty()) {
                break;
            }
        }
    }

    /**
     * Handles one deterministic normalization failure. Returns true when this record should
     * be skipped now (the caller has already reached the poison-attempt limit); false when
     * the caller should retry the batch after rebuilding the binding.
     */
    boolean skipNormalization(long projectId, String position, CdcTableBinding binding,
                              KafkaSourceFormatException e, KafkaSourceTableBindings bindings) {
        String table = binding.getTable();
        String key = "norm:" + position;
        if (isSkipped(key)) {
            return true;
        }
        int count = incrementAttempts(key);
        if (count < MqSourceBatch.POISON_SKIP_AFTER) {
            bindings.invalidate(table);
            return false;
        }
        log.error("MQ source project {}: skipping record {} table {} after {}"
                + " normalization failures ({})", projectId, position, table,
                count, e.messageKey());
        return true;
    }
}
