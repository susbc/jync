package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

class KafkaSourcePollOffsetsTest {

    @SuppressWarnings("unchecked")
    private final KafkaConsumer<String, String> consumer = mock(KafkaConsumer.class);
    private final KafkaSourceManager.PollOffsets offsets = new KafkaSourceManager.PollOffsets();
    private final TopicPartition active = new TopicPartition("events", 0);
    private final TopicPartition idle = new TopicPartition("events", 1);
    private final TopicPartition existing = new TopicPartition("events", 2);
    private final TopicPartition revoked = new TopicPartition("events", 3);

    @Test
    void latestGroupReplaysFirstRecordAndDoesNotAdvanceAnIdlePartition() {
        when(consumer.poll(any(Duration.class))).thenReturn(records(active, existing, revoked));
        when(consumer.assignment()).thenReturn(Set.of(active, idle, existing));
        Set<TopicPartition> readAndStillOwned = Set.of(active, existing);
        Map<TopicPartition, OffsetAndMetadata> committed = new LinkedHashMap<>();
        committed.put(active, null); // A newly assigned partition can have no position yet.
        committed.put(existing, new OffsetAndMetadata(15L));
        when(consumer.committed(readAndStillOwned)).thenReturn(committed);

        offsets.poll(consumer);
        offsets.rewind(consumer);

        verify(consumer).poll(any(Duration.class));
        verify(consumer).assignment();
        verify(consumer).committed(readAndStillOwned);
        verify(consumer).seek(active, 17L);
        verify(consumer).seek(existing, 15L);
        // In particular, no seekToEnd(idle): messages written after the failed poll
        // but before the seek would be silently discarded by that call.
        verifyNoMoreInteractions(consumer);
    }

    @Test
    void aFailedPollAndAnEmptyPollBothDiscardEarlierStartOffsets() {
        when(consumer.poll(any(Duration.class))).thenReturn(records(active))
                .thenThrow(new TimeoutException("broker unavailable"))
                .thenReturn(ConsumerRecords.empty());
        when(consumer.assignment()).thenReturn(Set.of(active));
        offsets.poll(consumer);

        assertThatThrownBy(() -> offsets.poll(consumer)).isInstanceOf(TimeoutException.class);
        offsets.rewind(consumer);
        offsets.poll(consumer);
        offsets.rewind(consumer);

        verify(consumer, never()).assignment();
        verify(consumer, never()).committed(any());
        verify(consumer, never()).seek(any(), anyLong());
    }

    @Test
    void noBrokerQueryWhenTheFailedBatchWasEntirelyRevoked() {
        when(consumer.poll(any(Duration.class))).thenReturn(records(revoked));
        when(consumer.assignment()).thenReturn(Set.of(idle));

        offsets.poll(consumer);
        offsets.rewind(consumer);

        verify(consumer).poll(any(Duration.class));
        verify(consumer).assignment();
        verifyNoMoreInteractions(consumer);
    }

    private static ConsumerRecords<String, String> records(TopicPartition... partitions) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> batches = new LinkedHashMap<>();
        for (TopicPartition tp : partitions) {
            batches.put(tp, List.of(
                    new ConsumerRecord<>(tp.topic(), tp.partition(), 17L, "key", "first"),
                    new ConsumerRecord<>(tp.topic(), tp.partition(), 18L, "key", "second")));
        }
        return new ConsumerRecords<>(batches, Map.of());
    }
}
