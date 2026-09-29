package com.ardazeybek.inventory;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    public static final String ORDERS_TOPIC = "orders";
    public static final String ORDERS_DLT_TOPIC = "orders.DLT";
    public static final String STOCK_RESULTS_TOPIC = "stock-results";

    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(ORDERS_TOPIC).partitions(3).replicas(1).build();
    }

    // The recoverer writes to the same partition number as the original record,
    // so the DLT needs at least as many partitions as "orders".
    @Bean
    NewTopic ordersDltTopic() {
        return TopicBuilder.name(ORDERS_DLT_TOPIC).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic stockResultsTopic() {
        return TopicBuilder.name(STOCK_RESULTS_TOPIC).partitions(3).replicas(1).build();
    }

    /**
     * Spring Boot plugs this bean into the auto-configured listener container.
     * A failing record is retried 2 more times, 1 second apart; after that it is
     * published to "orders.DLT" and the consumer moves on to the next record.
     * Deserialization errors skip the retries: retrying cannot fix bad JSON.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> jsonTemplate,
                                     ProducerFactory<Object, Object> producerFactory) {
        // A record that failed deserialization reaches the recoverer as raw byte[];
        // it must be forwarded as-is instead of being JSON-serialized again.
        KafkaTemplate<Object, Object> bytesTemplate = new KafkaTemplate<>(producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));

        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        // Same partition number as the original record, on "<topic>.DLT".
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
    }
}
