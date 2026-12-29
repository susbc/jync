package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Against an isolated PLAINTEXT test broker, run
 * mvn test -Dtest=KafkaSourcePollOffsetsIT -Djync.test.kafka.bootstrap=localhost:9092
 */
@EnabledIfSystemProperty(named = "jync.test.kafka.bootstrap", matches = ".+")
class KafkaSourcePollOffsetsIT {

    @Test
    void aMessageArrivingOnTheIdlePartitionDuringFailureIsStillDelivered() throws Exception {
        String broker = System.getProperty("jync.test.kafka.bootstrap");
        String topic = "jync-rewind-it-" + UUID.randomUUID();
        var active = new TopicPartition(topic, 0);
        var idle = new TopicPartition(topic, 1);
        Map<String, Object> cluster = Map.of("bootstrap.servers", broker);
        Map<String, Object> group = Map.of("bootstrap.servers", broker,
                ConsumerConfig.GROUP_ID_CONFIG, topic,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (Admin admin = Admin.create(cluster)) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
            try (var producer = new KafkaProducer<>(cluster, new StringSerializer(),
                    new StringSerializer());
                 var consumer = new KafkaConsumer<>(group, new StringDeserializer(),
                         new StringDeserializer())) {
                producer.send(new ProducerRecord<>(topic, 0, "key", "old"))
                        .get(30, TimeUnit.SECONDS);
                consumer.assign(List.of(active, idle));
                assertThat(consumer.position(active)).isEqualTo(1L);
                assertThat(consumer.position(idle)).isZero();
                var offsets = new KafkaSourceManager.PollOffsets();
                producer.send(new ProducerRecord<>(topic, 0, "key", "retry"))
                        .get(30, TimeUnit.SECONDS);
                assertThat(read(offsets, consumer, 1)).containsExactly("retry");

                // The failed batch is uncommitted. Resetting idle to LATEST here would
                // skip the record that arrived while the target was handling "retry".
                producer.send(new ProducerRecord<>(topic, 1, "key", "arrived"))
                        .get(30, TimeUnit.SECONDS);
                offsets.rewind(consumer);
                assertThat(consumer.position(active)).isEqualTo(1L);
                assertThat(consumer.position(idle)).isZero();
                assertThat(read(offsets, consumer, 2)).containsExactlyInAnyOrder("retry", "arrived");
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            }
        }
    }

    private List<String> read(KafkaSourceManager.PollOffsets offsets,
                              KafkaConsumer<String, String> consumer, int count) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        List<String> values = new ArrayList<>();
        while (values.size() < count && System.nanoTime() < deadline) {
            offsets.poll(consumer).forEach(record -> values.add(record.value()));
        }
        return values;
    }
}
