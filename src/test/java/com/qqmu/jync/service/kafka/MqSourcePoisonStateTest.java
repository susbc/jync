package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;

class MqSourcePoisonStateTest {

    private final MqSourcePoisonState poison = new MqSourcePoisonState();

    @Test
    void emptyKafkaPollAndCommittedOtherPartitionDoNotRestartTheRetryBudget() {
        var bad = kafkaRecord(0, 17L);
        var other = kafkaRecord(1, 17L);
        String key = "decode:" + KafkaSourceManager.positionOf(bad);
        assertThat(poison.incrementAttempts(key)).isOne();
        poison.acknowledge(ConsumerRecords.empty(), KafkaSourceManager::positionOf);
        assertThat(poison.incrementAttempts(key)).isEqualTo(2);
        poison.acknowledge(List.of(other), KafkaSourceManager::positionOf);
        assertThat(poison.incrementAttempts(key)).isEqualTo(3);
        assertThat(poison.isSkipped(key)).isTrue();

        // An earlier offset from the same partition must not clear a later skipped row.
        poison.acknowledge(List.of(kafkaRecord(0, 16L)), KafkaSourceManager::positionOf);
        assertThat(poison.isSkipped(key)).isTrue();
        poison.acknowledge(new ConsumerRecords<>(
                Map.of(new TopicPartition("events", 0), List.of(bad)), Map.of()),
                KafkaSourceManager::positionOf);
        assertThat(poison.isSkipped(key)).isFalse();
        assertThat(poison.incrementAttempts(key)).isOne();
    }

    @Test
    void rocketMqAcknowledgesOnlyTheDeliveredQueueAndBrokerAcrossAllStages() {
        MessageExt failing = rocketMessage("brokerA", 2);
        MessageExt otherQueue = rocketMessage("brokerA", 3);
        MessageExt otherBroker = rocketMessage("brokerB", 2);
        String position = RocketMqSourceManager.positionOf(failing);
        for (String stage : List.of("decode:", "norm:", "apply:")) {
            String key = stage + position;
            assertThat(poison.incrementAttempts(key)).isOne();
            poison.acknowledge(List.of(otherQueue), RocketMqSourceManager::positionOf);
            assertThat(poison.incrementAttempts(key)).isEqualTo(2);
            poison.acknowledge(List.of(otherBroker), RocketMqSourceManager::positionOf);
            assertThat(poison.incrementAttempts(key)).isEqualTo(3);
            assertThat(poison.isSkipped(key)).isTrue();
        }
        poison.acknowledge(List.of(failing), RocketMqSourceManager::positionOf);
        for (String stage : List.of("decode:", "norm:", "apply:")) {
            assertThat(poison.incrementAttempts(stage + position)).isOne();
        }
    }

    @Test
    void abandonedRecordsAreBoundedAndEvictionOnlyGrantsAnotherRetry() {
        String oldest = "apply:events-0@1";
        for (int i = 0; i < MqSourceBatch.POISON_SKIP_AFTER; i++) {
            poison.incrementAttempts(oldest);
        }
        assertThat(poison.isSkipped(oldest)).isTrue();
        for (int i = 0; i < MqSourcePoisonState.MAX_TRACKED_FAILURES; i++) {
            poison.incrementAttempts("decode:events-1@" + i);
        }
        assertThat(poison.isSkipped(oldest)).isFalse();
        assertThat(poison.incrementAttempts(oldest)).isOne();
    }

    private static ConsumerRecord<String, String> kafkaRecord(int partition, long offset) {
        return new ConsumerRecord<>("events", partition, offset, "key", "payload");
    }

    private static MessageExt rocketMessage(String broker, int queueId) {
        MessageExt message = new MessageExt();
        message.setTopic("events");
        message.setBrokerName(broker);
        message.setQueueId(queueId);
        message.setQueueOffset(17L);
        return message;
    }
}
