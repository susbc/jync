package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import ch.qos.logback.classic.Level;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.sync.SyncContext;

class MqSourceBatchTest {

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        meta.getColumns().add(id);
        meta.getPrimaryKeys().add("ID");
        return CdcTableBinding.of("kafka", "orders", meta, "orders", null);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("NAME", name);
        return row;
    }

    @Test
    void classifiesDeterministicRowErrorsButNotConnectivityErrors() {
        assertThat(MqSourceBatch.isDeterministicRowError(
                new SQLException("value too long", "22001"))).isTrue();
        assertThat(MqSourceBatch.isDeterministicRowError(
                new RuntimeException(new SQLException("duplicate key", "23505")))).isTrue();
        assertThat(MqSourceBatch.isDeterministicRowError(
                new SQLException("connection refused", "08001"))).isFalse();
        assertThat(MqSourceBatch.isDeterministicRowError(
                new RuntimeException("boom"))).isFalse();
    }

    @Test
    void aDeterministicallyBadRowIsIsolatedAndSkippedAfterThreeAttempts() throws Exception {
        CdcTableBinding binding = binding();
        Project project = new Project();
        project.setId(7L);
        CdcTargetTransactionFactory targets = mock(CdcTargetTransactionFactory.class);
        when(targets.open(any(), any())).thenAnswer(invocation -> {
            CdcTargetTransaction target = mock(CdcTargetTransaction.class);
            doAnswer(call -> {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> rows = call.getArgument(1);
                if (rows.stream().anyMatch(r -> Long.valueOf(2L).equals(r.get("ID")))) {
                    throw new SQLException("value too long", "22001");
                }
                return null;
            }).when(target).applyUpserts(any(), any());
            return target;
        });
        List<MqSourceBatch.Group> groups = List.of(new MqSourceBatch.Group(
                binding, List.of(row(1L, "ok"), row(2L, "bad")), false,
                List.of("events-0@1", "events-0@2")));
        MqSourcePoisonState poison = new MqSourcePoisonState();

        assertThatThrownBy(() -> MqSourceBatch.applyIsolating(project, null, targets,
                groups, poison)).isInstanceOf(SQLException.class);
        assertThatThrownBy(() -> MqSourceBatch.applyIsolating(project, null, targets,
                groups, poison)).isInstanceOf(SQLException.class);

        long[] counts = MqSourceBatch.applyIsolating(project, null, targets, groups, poison);

        assertThat(counts[0]).isEqualTo(1L);
        assertThat(poison.isSkipped("apply:events-0@2")).isTrue();
        assertThat(poison.isSkipped("apply:events-0@1")).isFalse();
    }

    @Test
    void foreignKeysAndUnclassifiedIntegrityErrorsOverrideOtherRowErrors() {
        for (String state : List.of("23503", "23506", "23000", "23999")) {
            SQLException failure = new SQLException("integrity violation", state);
            assertThat(MqSourceBatch.isDeterministicRowError(failure)).as(state).isFalse();
            assertThat(MqSourceBatch.isDeterministicRowError(
                    new RuntimeException("duplicate key", failure))).as(state).isFalse();

            SQLException batch = new SQLException("value too long", "22001");
            batch.setNextException(failure);
            assertThat(MqSourceBatch.isDeterministicRowError(batch)).as(state).isFalse();
        }
        for (String text : List.of("ORA-02291", "ORA-02292", "violates foreign key constraint")) {
            assertThat(MqSourceBatch.isDeterministicRowError(
                    new SQLException("duplicate entry; " + text))).as(text).isFalse();
        }
    }

    @Test
    void lateParentCanBeReplayedAfterMoreThanThreeForeignKeyFailures() throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:");
             Statement sql = connection.createStatement()) {
            sql.execute("CREATE TABLE PARENTS (ID BIGINT PRIMARY KEY)");
            sql.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY,"
                    + " PARENT_ID BIGINT REFERENCES PARENTS(ID))");
            Project project = new Project();
            project.setId(1L);
            CdcTargetTransactionFactory targets = mock(CdcTargetTransactionFactory.class);
            CdcTargetTransaction tx = mock(CdcTargetTransaction.class);
            when(targets.open(any(), any())).thenReturn(tx);
            doAnswer(call -> {
                sql.executeUpdate("INSERT INTO ORDERS VALUES (1, 5)");
                return null;
            }).when(tx).applyUpserts(any(), any());

            List<MqSourceBatch.Group> groups = List.of(new MqSourceBatch.Group(binding(),
                    List.of(row(1, "child")), false, List.of("events-0@17")));
            MqSourcePoisonState poison = new MqSourcePoisonState();
            for (int attempt = 0; attempt <= MqSourceBatch.POISON_SKIP_AFTER; attempt++) {
                assertThatThrownBy(() -> MqSourceBatch.applyIsolating(project, null,
                        targets, groups, poison)).isInstanceOfSatisfying(SQLException.class,
                        e -> assertThat(e.getSQLState()).isEqualTo("23506"));
            }
            verify(tx, never()).commit();
            sql.executeUpdate("INSERT INTO PARENTS VALUES (5)");
            assertThat(MqSourceBatch.applyIsolating(project, null, targets, groups, poison))
                    .containsExactly(1L, 0L);
            verify(tx).commit();
            try (var rows = sql.executeQuery("SELECT PARENT_ID FROM ORDERS WHERE ID = 1")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(5L);
            }
        }
    }

    @Test
    void identicalRowsAtDifferentOffsetsAreIsolatedIndependentlyAndLogNoPayload() throws Exception {
        Project project = new Project();
        project.setId(7L);
        project.setTargetKind(SyncTargetKind.REDIS); // infer the binding locally
        SyncConfig config = new SyncConfig();
        SyncContext ctx = SyncContext.builder().project(project).config(config).build();
        KafkaSourceTableBindings bindings = new KafkaSourceTableBindings(ctx, config);
        KafkaSourceEvent event = new KafkaSourceEvent("shop", "orders",
                KafkaSourceEvent.Op.UPSERT, row(1, "sensitive-row"), Map.of("ID", 1L));
        MqSourcePoisonState poison = new MqSourcePoisonState();
        List<MqSourceBatch.Group> groups = MqSourceBatch.group(7L,
                List.of(new MqSourceBatch.Item(event, "events-0@17"),
                        new MqSourceBatch.Item(event, "events-0@18")), bindings, poison, null);
        CdcTargetTransactionFactory targets = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction tx = mock(CdcTargetTransaction.class);
        when(targets.open(any(), any())).thenReturn(tx);
        SQLException failure = new SQLException("rejected sensitive-driver-value", "22001", 123);
        doThrow(failure).when(tx).applyUpserts(any(), any());
        assertThat(MqSourceBatch.failureDetail(new RuntimeException(failure)))
                .contains("22001", "123").doesNotContain("sensitive-driver-value");

        var logs = LogCapture.attach(MqSourceBatch.class);
        try {
            // The third delivery skips offset 17 but must still fail on offset 18.
            for (int attempt = 0; attempt < 4; attempt++) {
                assertThatThrownBy(() -> MqSourceBatch.applyIsolating(project, ctx,
                        targets, groups, poison)).isSameAs(failure);
            }
            assertThat(MqSourceBatch.applyIsolating(project, ctx, targets, groups, poison))
                    .containsExactly(0L, 0L);
            assertThat(LogCapture.messagesAt(Level.ERROR, logs))
                    .hasSize(2).first().asString().contains("events-0@17");
            assertThat(LogCapture.messagesAt(Level.ERROR, logs).get(1)).contains("events-0@18");
            assertThat(LogCapture.messagesAt(Level.WARN, logs)).hasSize(4);
            assertThat(logs.list).allSatisfy(log -> assertThat(log.getFormattedMessage())
                    .contains("orders", "22001").doesNotContain("sensitive-row",
                            "sensitive-driver-value"));
        } finally {
            LogCapture.detach(MqSourceBatch.class, logs);
        }
    }
}
