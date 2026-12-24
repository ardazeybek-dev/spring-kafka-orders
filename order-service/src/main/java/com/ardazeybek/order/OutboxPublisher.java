package com.ardazeybek.order;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletionException;

/**
 * Sends the saved messages to Kafka, oldest first.
 * A message is deleted only after the broker confirmed it. A crash between the two sends it again
 * with the same eventId, which the consumer recognizes.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPublisher(OutboxRepository outboxRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval:500ms}")
    public void publishPending() {
        for (OutboxMessage message : outboxRepository.findTop100ByOrderById()) {
            try {
                var sent = kafkaTemplate.send(message.getTopic(), message.getMessageKey(), message.getPayload())
                        .join().getRecordMetadata();
                log.info("Published outbox message {} to {}-{} offset {}",
                        message.getId(), sent.topic(), sent.partition(), sent.offset());
            } catch (KafkaException | CompletionException ex) {
                // Stop here: sending the next message first would break the order.
                log.warn("Kafka is not reachable, outbox message {} will be retried: {}",
                        message.getId(), ex.getMessage());
                return;
            }
            outboxRepository.deleteById(message.getId());
        }
    }
}
