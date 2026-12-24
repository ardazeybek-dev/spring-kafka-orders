package com.ardazeybek.order;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPublisherTest {

    private OutboxRepository outboxRepository;
    private KafkaTemplate<String, String> kafkaTemplate;
    private OutboxPublisher publisher;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        outboxRepository = mock(OutboxRepository.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        publisher = new OutboxPublisher(outboxRepository, kafkaTemplate);
        when(outboxRepository.findTop100ByOrderById()).thenReturn(List.of(message(1L), message(2L)));
    }

    @Test
    void aMessageIsDeletedOnlyAfterItWasSent() {
        when(kafkaTemplate.send("orders", "1", "{1}")).thenReturn(confirmed());
        when(kafkaTemplate.send("orders", "2", "{2}")).thenReturn(confirmed());

        publisher.publishPending();

        var steps = inOrder(kafkaTemplate, outboxRepository);
        steps.verify(kafkaTemplate).send("orders", "1", "{1}");
        steps.verify(outboxRepository).deleteById(1L);
        steps.verify(kafkaTemplate).send("orders", "2", "{2}");
        steps.verify(outboxRepository).deleteById(2L);
    }

    @Test
    void anUnconfirmedMessageIsKeptAndHoldsBackTheNextOne() {
        when(kafkaTemplate.send("orders", "1", "{1}"))
                .thenReturn(CompletableFuture.failedFuture(new KafkaException("no confirmation")));

        publisher.publishPending();

        verify(outboxRepository, never()).deleteById(any());
        verify(kafkaTemplate, never()).send("orders", "2", "{2}");
    }

    @Test
    void aMessageThatCannotEvenBeHandedOverIsKept() {
        when(kafkaTemplate.send("orders", "1", "{1}")).thenThrow(new KafkaException("no broker"));

        publisher.publishPending();

        verify(outboxRepository, never()).deleteById(any());
    }

    private static OutboxMessage message(long id) {
        var message = new OutboxMessage("orders", String.valueOf(id), "{" + id + "}");
        ReflectionTestUtils.setField(message, "id", id);
        return message;
    }

    private static CompletableFuture<SendResult<String, String>> confirmed() {
        var metadata = new RecordMetadata(new TopicPartition("orders", 0), 0, 0, 0, 0, 0);
        return CompletableFuture.completedFuture(new SendResult<>(null, metadata));
    }
}
