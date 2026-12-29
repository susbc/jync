package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Shared batch folding for Kafka and RocketMQ sources. Both managers receive decoded events
 * from a single queue/partition stream, resolve/create target-table bindings, split runs at
 * layout changes, normalize rows against the binding and apply the resulting groups in one
 * target transaction. Keeping this in one place prevents the two source transports from
 * drifting on poison-message handling or row-ordering semantics.
 */
@Slf4j
final class MqSourceBatch {

    /** Attempts at one malformed record before it is skipped with an ERROR. */
    static final int POISON_SKIP_AFTER = 3;

    /** Keep the broker position through filtering, normalization and layout splits. */
    record Item(KafkaSourceEvent event, String position) {
    }

    record Group(CdcTableBinding binding, List<Map<String, Object>> rows, boolean delete,
                 List<String> positions) {
        Group {
            if (positions.size() != rows.size()) {
                throw new IllegalArgumentException("Each MQ row must have a broker position");
            }
        }
    }

    private MqSourceBatch() {
    }

    static String requireTopic(SyncConfig config) {
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("error.project.kafkaSource.topic.required");
        }
        return topic.trim();
    }

    static String resolveGroupId(SyncConfig config, Long projectId) {
        String configured = config.getKafkaSourceConsumerGroup();
        return configured == null || configured.isBlank()
                ? "jync-project-" + projectId : configured.trim();
    }

    /**
     * Groups consecutive same-table/same-operation events, resolving each group's binding
     * and normalizing every row before any target transaction is opened. A DELETE for a target
     * table that does not exist yet is skipped; other binding errors propagate to the caller.
     */
    static List<Group> group(long projectId, List<Item> items,
                             KafkaSourceTableBindings bindings,
                             MqSourcePoisonState poison,
                             BooleanSupplier stopRequested) throws SQLException {
        List<Group> groups = new ArrayList<>();
        int index = 0;
        while (index < items.size()) {
            if (stopRequested != null && stopRequested.getAsBoolean()) {
                return groups;
            }
            Item first = items.get(index);
            int runEnd = index + 1;
            while (runEnd < items.size()) {
                Item next = items.get(runEnd);
                if (next.event().op() != first.event().op()
                        || !next.event().table().equalsIgnoreCase(first.event().table())) {
                    break;
                }
                runEnd++;
            }
            CdcTableBinding binding;
            try {
                binding = bindings.resolve(first.event().table(), first.event().row(),
                        first.event().pk(), first.event().op() == KafkaSourceEvent.Op.UPSERT);
            } catch (KafkaSourceFormatException e) {
                if (first.event().op() == KafkaSourceEvent.Op.DELETE
                        && "error.project.kafkaSource.tableMissing".equals(e.messageKey())) {
                    // The table does not exist yet, so there is no row to delete; a later
                    // UPSERT in the same topic can create it. Skipping keeps a
                    // delete-before-insert sequence from blocking the topic forever.
                    log.info("Skipping a DELETE for table {} on MQ source project {}: the"
                            + " target table does not exist yet", first.event().table(),
                            projectId);
                    index = runEnd;
                    continue;
                }
                throw e;
            } catch (SQLException e) {
                bindings.invalidate(first.event().table());
                throw e;
            }
            // A producer rolling out a new column must not lose it just because the first
            // record of this run was written with the old layout: split the run where the
            // layout changes, so the new records get a re-read/extended binding.
            int end = index + 1;
            while (end < runEnd
                    && KafkaSourceTableBindings.covers(binding,
                            items.get(end).event().row())) {
                end++;
            }
            boolean delete = first.event().op() == KafkaSourceEvent.Op.DELETE;
            List<Map<String, Object>> rows = new ArrayList<>(end - index);
            List<String> positions = new ArrayList<>(end - index);
            for (int i = index; i < end; i++) {
                Item item = items.get(i);
                KafkaSourceEvent event = item.event();
                try {
                    rows.add(delete ? bindings.normalizeKey(binding, event.row())
                            : bindings.normalize(binding, event.row()));
                    positions.add(item.position());
                } catch (KafkaSourceFormatException e) {
                    // The event disagreed with the cached/read layout; rebuild it, and
                    // after repeated failures skip this record instead of looping.
                    if (!poison.skipNormalization(projectId, item.position(), binding,
                            e, bindings)) {
                        throw e;
                    }
                }
            }
            if (!rows.isEmpty()) {
                groups.add(new Group(binding, rows, delete, positions));
            }
            index = end;
        }
        return groups;
    }

    /**
     * Only isolate recognized row failures. The same child row can succeed once its parent
     * arrives. A foreign key error (or an ambiguous integrity state such as 23000) anywhere
     * in a JDBC batch must override a more specific error on a different row.
     */
    static boolean isDeterministicRowError(Throwable failure) {
        if (failure == null) {
            return false;
        }
        boolean rowError = false;
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        ArrayDeque<Throwable> pending = new ArrayDeque<>();
        pending.add(failure);
        while (!pending.isEmpty()) {
            Throwable cause = pending.remove();
            if (!seen.add(cause)) {
                continue;
            }
            if (cause.getCause() != null) {
                pending.add(cause.getCause());
            }
            if (cause instanceof SQLException sql) {
                if (sql.getNextException() != null) {
                    pending.add(sql.getNextException());
                }
                String state = sql.getSQLState();
                if (state != null && !state.isBlank()) {
                    state = state.trim();
                    if (state.startsWith("22") || state.startsWith("21")
                            || state.equals("23502") || state.equals("23505")
                            || state.equals("23514")) {
                        rowError = true;
                    } else if (state.startsWith("23") || state.startsWith("08")
                            || state.startsWith("40")) {
                        return false;
                    }
                }
            }
            String message = cause.getMessage();
            if (message == null) {
                continue;
            }
            String lower = message.toLowerCase(Locale.ROOT);
            if (lower.contains("ora-02291") || lower.contains("ora-02292")
                    || lower.contains("foreign key") || lower.contains("referential integrity")) {
                return false;
            }
            if (lower.contains("ora-12899") || lower.contains("ora-01400")
                    || lower.contains("ora-00001") || lower.contains("ora-02290")
                    || lower.contains("data too long") || lower.contains("value too large")
                    || lower.contains("duplicate entry") || lower.contains("duplicate key")
                    || lower.contains("violates unique constraint")
                    || lower.contains("violates not-null constraint")
                    || lower.contains("violates check constraint")) {
                rowError = true;
            }
        }
        return rowError;
    }

    /** JDBC exception text can include the failing SQL, primary key and complete row. */
    static String failureDetail(Throwable failure) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof SQLException sql) {
                return sql.getClass().getSimpleName() + " SQLState=" + sql.getSQLState()
                        + " code=" + sql.getErrorCode();
            }
        }
        return failure.getClass().getSimpleName();
    }

    /**
     * Slow path after a deterministic row error: applies each normalized row in its own
     * target transaction, so one bad row can be identified and quarantined after
     * {@link #POISON_SKIP_AFTER} failures without dropping the rest of the batch. A bad row
     * below the limit rethrows (offsets stay uncommitted and the batch is retried), which
     * preserves the existing at-least-once retry semantics.
     */
    static long[] applyIsolating(Project project, SyncContext ctx,
                                 CdcTargetTransactionFactory targets, List<Group> groups,
                                 MqSourcePoisonState poison) throws SQLException {
        long upserts = 0;
        long deletes = 0;
        for (Group group : groups) {
            for (int i = 0; i < group.rows().size(); i++) {
                Map<String, Object> row = group.rows().get(i);
                String position = group.positions().get(i);
                String key = "apply:" + position;
                if (poison.isSkipped(key)) {
                    continue;
                }
                try (CdcTargetTransaction target = targets.open(project, ctx)) {
                    if (group.delete()) {
                        target.applyDeletes(group.binding(), List.of(row));
                    } else {
                        target.applyUpserts(group.binding(), List.of(row));
                    }
                    target.commit();
                } catch (SQLException | RuntimeException e) {
                    if (!isDeterministicRowError(e)) {
                        throw e;
                    }
                    int attempts = poison.incrementAttempts(key);
                    if (attempts < POISON_SKIP_AFTER) {
                        log.warn("MQ source project {}: record {} table {} failed"
                                + " ({}/{}), will retry: {}", project.getId(), position,
                                group.binding().getTable(), attempts, POISON_SKIP_AFTER,
                                failureDetail(e));
                        throw e;
                    }
                    log.error("MQ source project {}: skipping record {} table {} after {}"
                            + " deterministic target failures: {}", project.getId(), position,
                            group.binding().getTable(), attempts, failureDetail(e));
                    continue;
                }
                if (group.delete()) {
                    deletes++;
                } else {
                    upserts++;
                }
            }
        }
        return new long[]{upserts, deletes};
    }

    /** Applies groups in source order and returns {upserts, deletes}. */
    static long[] apply(CdcTargetTransaction target, List<Group> groups) throws SQLException {
        long upserts = 0;
        long deletes = 0;
        for (Group group : groups) {
            if (group.delete()) {
                target.applyDeletes(group.binding(), group.rows());
                deletes += group.rows().size();
            } else {
                target.applyUpserts(group.binding(), group.rows());
                upserts += group.rows().size();
            }
        }
        return new long[]{upserts, deletes};
    }
}
