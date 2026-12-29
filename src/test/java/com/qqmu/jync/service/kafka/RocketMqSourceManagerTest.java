package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.impl.consumer.ProcessQueue;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.RedisProjectionConfig;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.projection.redis.RedisMutation;
import com.qqmu.jync.service.projection.redis.RedisProjectionWriter;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import tools.jackson.databind.ObjectMapper;

class RocketMqSourceManagerTest {
    private final DefaultMQPushConsumer consumer = mock(DefaultMQPushConsumer.class);
    private final RedisProjectionWriter writer = mock(RedisProjectionWriter.class);
    private final ProcessQueue queue = new ProcessQueue();
    private RocketMqSourceManager manager;
    private MessageListenerOrderly listener;

    @BeforeEach
    void startConsumer() {
        Project project = new Project();
        project.setId(7L);
        project.setEnabled(true);
        project.setSourceKind(SyncSourceKind.ROCKETMQ);
        project.setSourceKafkaId(1L);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(2L);
        SyncConfig config = new SyncConfig();
        config.setKafkaSourceTopic("events");
        config.setRedisProjection(RedisProjectionConfig.defaultFor(7L));
        SyncContext ctx = SyncContext.builder().project(project).config(config).build();
        SyncContextFactory contexts = mock(SyncContextFactory.class);
        when(contexts.buildForKafkaSource(eq(project), any(), any(), any())).thenReturn(ctx);
        SyncLockService locks = mock(SyncLockService.class);
        when(locks.tryAcquireForDaemon(eq(7L), anyLong()))
                .thenReturn(mock(SyncLockService.LockHandle.class));
        KafkaTargetRepository sources = mock(KafkaTargetRepository.class);
        KafkaTarget source = new KafkaTarget();
        source.setMqType(MqType.ROCKETMQ);
        when(sources.findById(1L)).thenReturn(Optional.of(source));
        RocketMqClients clients = mock(RocketMqClients.class);
        when(clients.consumer(any(), any(), any(), any(), any())).thenReturn(consumer);
        RedisTargetService targets = mock(RedisTargetService.class);
        when(targets.find(2L)).thenReturn(Optional.of(new RedisTarget()));

        manager = new RocketMqSourceManager(contexts, locks, mock(SyncTaskStore.class),
                sources, clients, new KafkaSourceDecoder(new ObjectMapper()), null,
                new SyncProperties(), targets, writer);
        manager.ensureStarted(project);
        var captor = ArgumentCaptor.forClass(MessageListenerOrderly.class);
        verify(consumer).registerMessageListener(captor.capture());
        listener = captor.getValue();
    }

    @AfterEach
    void stopConsumer() {
        manager.ensureStopped(7L);
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 8})
    void multiplePartialRowsCanExhaustTheirOwnBudgetsWithoutRestarting(int partials) {
        enqueue(partials);
        assertRetrying(partials * (MqSourceBatch.POISON_SKIP_AFTER - 1));
        verifyNoInteractions(writer);
        assertThat(deliver()).isEqualTo(ConsumeOrderlyStatus.SUCCESS);
        assertThat(queue.getMsgCount().get()).isZero();
        ArgumentCaptor<List<RedisMutation>> mutations = ArgumentCaptor.captor();
        verify(writer).apply(any(), mutations.capture());
        assertThat(mutations.getValue()).extracting(RedisMutation::key)
                .containsExactly("jync:7:orders:1", "jync:7:orders:3");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void tenTargetOutagesStillStopTheConsumerEvenAfterIsolatingARow(int partials) {
        enqueue(partials);
        doThrow(new IllegalStateException("target unavailable")).when(writer).apply(any(), any());
        int retries = partials * (MqSourceBatch.POISON_SKIP_AFTER - 1);
        assertRetrying(retries + 9);
        assertThat(deliver()).isEqualTo(ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT);
        verify(writer, times(10)).apply(any(), any());
        verify(consumer, timeout(5_000)).shutdown();
        assertThat(manager.isRunning(7L)).isFalse();
        assertThat(queue.getMsgCount().get()).isEqualTo(partials + 2);
    }

    private void assertRetrying(int count) {
        for (int i = 1; i <= count; i++) {
            assertThat(deliver()).isEqualTo(ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT);
            assertThat(manager.status(7L)).as("consumer on delivery %d", i)
                    .isNotNull().matches(RocketMqSourceManager.Status::running);
        }
    }

    private void enqueue(int partials) {
        List<MessageExt> batch = new ArrayList<>();
        batch.add(message(0, 1, true));
        for (int i = 1; i <= partials; i++) {
            // Identical malformed events at different offsets have independent budgets.
            batch.add(message(i, 2, false));
        }
        batch.add(message(partials + 1, 3, true));
        queue.putMessage(batch);
    }

    private static MessageExt message(int offset, int id, boolean complete) {
        String json = """
                {"op":"UPSERT","table":"orders","pk":{"id":%d},"after":{"id":%d%s}}
                """.formatted(id, id, complete ? ",\"amount\":100" : "");
        MessageExt message = new MessageExt();
        message.setTopic("events");
        message.setBrokerName("broker1");
        message.setQueueId(1);
        message.setQueueOffset(offset);
        message.setBody(json.getBytes(StandardCharsets.UTF_8));
        return message;
    }

    private ConsumeOrderlyStatus deliver() {
        List<MessageExt> messages = queue.takeMessages(64);
        ConsumeOrderlyStatus result = listener.consumeMessage(messages,
                new ConsumeOrderlyContext(new MessageQueue("events", "broker1", 1)));
        if (result == ConsumeOrderlyStatus.SUCCESS) {
            queue.commit();
        } else {
            queue.makeMessageToConsumeAgain(messages);
        }
        return result;
    }
}
