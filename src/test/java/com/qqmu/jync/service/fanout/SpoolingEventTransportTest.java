package com.qqmu.jync.service.fanout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import tools.jackson.databind.json.JsonMapper;

class SpoolingEventTransportTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void eachTargetReadsTheWholeStreamAndResumesFromItsAcknowledgedOffset(@TempDir Path dir)
            throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription a = transport.subscribe("a");
        EventTransport.Subscription b = transport.subscribe("b");
        transport.publish(row("tx-1", 1L));
        transport.publish(row("tx-2", 2L));

        ChangeEvent first = a.poll(Duration.ofSeconds(1));
        assertThat(first.row()).containsEntry("id", 1L);
        a.ack(first);
        assertThat(b.poll(Duration.ofSeconds(1))).isNotNull();
        assertThat(b.poll(Duration.ofSeconds(1))).isNotNull();
        transport.close();

        SpoolingEventTransport reopened = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription a2 = reopened.subscribe("a");
        ChangeEvent next = a2.poll(Duration.ofSeconds(1));
        assertThat(next.transactionId()).isEqualTo("tx-2");
        reopened.close();
    }

    @Test
    void rewindingReplaysAnEventThatWasPolledButNotAcked(@TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription sub = transport.subscribe("rewind");
        transport.publish(row("tx-1", 1L));

        ChangeEvent first = sub.poll(Duration.ofSeconds(1));
        assertThat(first.transactionId()).isEqualTo("tx-1");
        // A worker died after polling but before applying/acking; the replacement rewinds.
        sub.rewindToAck();

        ChangeEvent replayed = sub.poll(Duration.ofSeconds(1));
        assertThat(replayed.transactionId()).isEqualTo("tx-1");
        transport.close();
    }

    @Test
    void ackingWhenCaughtUpTruncatesTheSpool(@TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription sub = transport.subscribe("caught-up");
        transport.publish(row("tx-1", 1L));

        ChangeEvent event = sub.poll(Duration.ofSeconds(1));
        sub.ack(event);

        assertThat(java.nio.file.Files.size(dir.resolve("caught-up.log"))).isZero();
        transport.close();
    }

    @Test
    void statusCountsOnlyAcknowledgedFramesAsConsumed(@TempDir Path dir) throws Exception {
        long frame = frameSize();
        assertThat(SpoolingEventTransport.usage(dir, "status"))
                .isEqualTo(new SpoolingEventTransport.Usage(0, 0));
        try (var transport = new SpoolingEventTransport(dir, 3 * frame, mapper)) {
            var sub = transport.subscribe("status");
            transport.publishBatch(List.of(commit(1), commit(2)));
            var first = sub.poll(Duration.ZERO);
            assertThat(SpoolingEventTransport.usage(dir, "status"))
                    .isEqualTo(new SpoolingEventTransport.Usage(2 * frame, 2 * frame));
            sub.ack(first);
            assertThat(SpoolingEventTransport.usage(dir, "status"))
                    .isEqualTo(new SpoolingEventTransport.Usage(2 * frame, frame));
            sub.ack(sub.poll(Duration.ZERO));
            assertThat(SpoolingEventTransport.usage(dir, "status"))
                    .isEqualTo(new SpoolingEventTransport.Usage(0, 0));
        }
    }

    @Test
    void aStaleOffsetOnAnEmptySpoolCannotSkipTheNextBatch(@TempDir Path dir) throws Exception {
        // A restart after the old drain sequence truncated the log but left its old offset.
        Files.writeString(dir.resolve("drained.offset"), Long.toString(frameSize()));
        try (var transport = new SpoolingEventTransport(dir, 3 * frameSize(), mapper)) {
            transport.subscribe("drained");
            transport.publish(commit(1));
        }
        try (var reopened = new SpoolingEventTransport(dir, 3 * frameSize(), mapper)) {
            var sub = reopened.subscribe("drained");
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(1));
        }
    }

    @Test
    void oneOutstandingEventDoesNotEventuallyFillTheSpool(@TempDir Path dir) throws Exception {
        long cap = 3 * frameSize();
        try (var transport = new SpoolingEventTransport(dir, cap, mapper)) {
            var sub = transport.subscribe("busy");
            transport.publish(commit(1));
            transport.publish(commit(2));
            for (int i = 3; i <= 9; i++) {
                ChangeEvent event = sub.poll(Duration.ZERO);
                assertThat(event).isEqualTo(commit(i - 2));
                sub.ack(event);
                transport.publish(commit(i));
                assertThat(Files.size(dir.resolve("busy.log"))).isLessThanOrEqualTo(cap);
            }
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(8));
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(9));
            assertThat(transport.needsRebaseline()).isFalse();
        }
    }

    @Test
    void compactionPreservesReadAheadAndReplaysOnlyUnackedFrames(@TempDir Path dir)
            throws Exception {
        long cap = 3 * frameSize();
        try (var transport = new SpoolingEventTransport(dir, cap, mapper)) {
            var sub = transport.subscribe("batch");
            transport.publishBatch(List.of(commit(1), commit(2)));
            sub.ack(sub.poll(Duration.ZERO));
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(2));
            // The worker is still applying the second event when the publisher needs space.
            transport.publishBatch(List.of(commit(3), commit(4)));
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(3));
            sub.rewindToAck();
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(2));
        }
        try (var reopened = new SpoolingEventTransport(dir, cap, mapper)) {
            var sub = reopened.subscribe("batch");
            for (int i = 2; i <= 4; i++) {
                assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(i));
            }
            assertThat(sub.poll(Duration.ZERO)).isNull();
        }
    }

    @Test
    void readingWithoutAcknowledgingDoesNotFreeSpace(@TempDir Path dir) throws Exception {
        try (var transport = new SpoolingEventTransport(dir, 2 * frameSize(), mapper)) {
            var sub = transport.subscribe("slow");
            transport.publishBatch(List.of(commit(1), commit(2)));
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(1));
            assertThatThrownBy(() -> transport.publish(commit(3)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("byte cap");
            assertThat(sub.failed()).isTrue();
            assertThat(transport.needsRebaseline()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void restartOnEitherSideOfTheLogSwapKeepsTheSameSuffix(boolean swapped, @TempDir Path dir)
            throws Exception {
        long cap = 3 * frameSize();
        try (var transport = new SpoolingEventTransport(dir, cap, mapper)) {
            var sub = transport.subscribe("restart");
            transport.publishBatch(List.of(commit(1), commit(2), commit(3)));
            sub.ack(sub.poll(Duration.ZERO));
        }
        Path log = dir.resolve("restart.log");
        Path offset = dir.resolve("restart.offset");
        Path temp = dir.resolve("restart.log.tmp");
        byte[] original = Files.readAllBytes(log);
        int ack = Integer.parseInt(Files.readString(offset));
        Files.write(temp, java.util.Arrays.copyOfRange(original, ack, original.length));
        Files.writeString(offset, "compact:" + original.length + ":" + ack);
        if (swapped) {
            Files.move(temp, log, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
        assertThat(SpoolingEventTransport.usage(dir, "restart")).isEqualTo(
                new SpoolingEventTransport.Usage(Files.size(log), original.length - ack));
        assertThat(Files.readString(offset)).isEqualTo("compact:" + original.length + ":" + ack);
        try (var reopened = new SpoolingEventTransport(dir, cap, mapper)) {
            var sub = reopened.subscribe("restart");
            assertThat(Files.readString(offset)).isEqualTo(swapped ? "0" : Integer.toString(ack));
            assertThat(temp).doesNotExist();
            reopened.publish(commit(4));
            for (int i = 2; i <= 4; i++) {
                assertThat(sub.poll(Duration.ZERO)).isEqualTo(commit(i));
            }
            assertThat(sub.poll(Duration.ZERO)).isNull();
        }
    }

    @Test
    void failedOffsetWriteDoesNotLetThePublisherDiscardUnackedEvents(@TempDir Path dir)
            throws Exception {
        try (var transport = new SpoolingEventTransport(dir, 2 * frameSize(), mapper)) {
            var sub = transport.subscribe("blocked");
            transport.publishBatch(List.of(commit(1), commit(2)));
            ChangeEvent first = sub.poll(Duration.ZERO);
            Files.createDirectory(dir.resolve("blocked.offset.tmp"));
            assertThatThrownBy(() -> sub.ack(first)).isInstanceOf(IllegalStateException.class);
            sub.rewindToAck();
            assertThat(sub.poll(Duration.ZERO)).isEqualTo(first);
            assertThatThrownBy(() -> transport.publish(commit(3)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("byte cap");
        }
    }

    @Test
    void anIdlePollParksInsteadOfSpinning(@TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription sub = transport.subscribe("idle");

        long started = System.nanoTime();
        assertThat(sub.poll(Duration.ofMillis(120))).isNull();
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;

        // Without the wait every worker looped seek+readInt at EOF and burned a core.
        assertThat(elapsedMs).isGreaterThanOrEqualTo(90L);
        transport.close();
    }

    @Test
    void aCappedTargetsDroppedWindowIsMarkedForRebaseline(@TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 64, mapper);
        transport.subscribe("capped");
        assertThatThrownBy(() -> transport.publish(row("tx-1", 1L)))
                .isInstanceOf(IllegalStateException.class);

        assertThat(transport.needsRebaseline()).isTrue();
        transport.clearRebaselineMarks();
        assertThat(transport.needsRebaseline()).isFalse();
        transport.close();
        // The marker is on disk, so a restart (a fresh transport) still sees it.
    }

    @Test
    void aFailedSpoolIsResetBeforeThePendingRebaseline(@TempDir Path dir) throws Exception {
        SpoolingEventTransport failing = new SpoolingEventTransport(dir, 64, mapper);
        failing.subscribe("target");
        assertThatThrownBy(() -> failing.publish(row("tx-1", 1L)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(failing.needsRebaseline()).isTrue();
        failing.close();

        // A full baseline would keep hitting the same cap (and its barrier could never
        // complete); reopening with the marker present resets the log/offset instead.
        SpoolingEventTransport reopened = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription sub = reopened.subscribe("target");
        reopened.publish(row("tx-2", 2L));
        ChangeEvent event = sub.poll(Duration.ofSeconds(1));
        assertThat(event).isNotNull();
        assertThat(event.transactionId()).isEqualTo("tx-2");
        // The marker itself stays until the baseline actually finished.
        assertThat(reopened.needsRebaseline()).isTrue();
        reopened.close();
    }

    @Test
    void aCrashMidRecordDoesNotBrickTheTarget(@TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription sub = transport.subscribe("torn");
        transport.publish(row("tx-1", 1L));
        transport.close();

        // The writer died after the 4-byte length but before the payload.
        try (java.io.RandomAccessFile tail = new java.io.RandomAccessFile(
                dir.resolve("torn.log").toFile(), "rw")) {
            tail.seek(tail.length());
            tail.writeInt(64);
        }

        SpoolingEventTransport reopened = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription resumed = reopened.subscribe("torn");

        ChangeEvent first = resumed.poll(Duration.ofSeconds(1));
        assertThat(first).isNotNull();
        assertThat(first.transactionId()).isEqualTo("tx-1");
        // The torn tail was cut, so the next poll is empty instead of failing forever.
        assertThat(resumed.poll(Duration.ofMillis(50))).isNull();
        reopened.close();
    }

    @Test
    void exceedingThePerTargetCapFailsThatTargetVisiblyWithoutAbortingTheCapture(
            @TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 64, mapper);
        EventTransport.Subscription slow = transport.subscribe("slow");

        // The capture is told the batch was not fully published so it does not advance
        // its shared anchor past an event this target never received.
        assertThatThrownBy(() -> transport.publish(row("tx-1", 1L)))
                .isInstanceOf(IllegalStateException.class);

        assertThatThrownBy(() -> slow.poll(Duration.ofSeconds(1)))
                .isInstanceOf(FanoutFatalTargetException.class)
                .hasMessageContaining("no longer writable");
        transport.close();
    }

    @Test
    void aPublishedBatchIsReadBackInOrder(@TempDir Path dir) throws Exception {
        SpoolingEventTransport transport = new SpoolingEventTransport(dir, 1_000_000, mapper);
        EventTransport.Subscription sub = transport.subscribe("batch");
        ChangeEvent first = row("tx-1", 1L);
        ChangeEvent second = row("tx-1", 2L);
        ChangeEvent commit = ChangeEvent.commit("0/2", "tx-1", 1L);

        transport.publishBatch(List.of(first, second, commit));

        assertThat(sub.poll(Duration.ofSeconds(1)).row()).containsEntry("id", 1L);
        assertThat(sub.poll(Duration.ofSeconds(1)).row()).containsEntry("id", 2L);
        assertThat(sub.poll(Duration.ofSeconds(1)).kind()).isEqualTo(ChangeEvent.EventKind.COMMIT);
        assertThat(transport.needsRebaseline()).isFalse();
        transport.close();
    }

    private static ChangeEvent commit(int id) {
        return ChangeEvent.commit("0/" + id, "tx-" + id, id);
    }

    private static long frameSize() {
        return Integer.BYTES + EventCodec.serialize(commit(1)).length;
    }

    private static ChangeEvent row(String tx, long id) {
        return ChangeEvent.row("0/" + id, tx, "app", "orders",
                ChangeEvent.ChangeOperation.UPSERT, Map.of("id", id), null, 1L);
    }
}
