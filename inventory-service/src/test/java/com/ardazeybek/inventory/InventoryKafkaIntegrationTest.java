package com.ardazeybek.inventory;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real listener, error handler and database against an in-memory Kafka broker.
 * The test talks to Kafka with plain strings, exactly like another service would.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3)
@DirtiesContext
class InventoryKafkaIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private ProductRepository productRepository;

    private KafkaTemplate<String, String> producer;
    private Consumer<String, String> consumer;

    @BeforeEach
    void setUp() {
        producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer()));

        Map<String, Object> props = KafkaTestUtils.consumerProps("test-" + UUID.randomUUID(), "false", broker);
        consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        consumer.subscribe(List.of(KafkaConfig.STOCK_RESULTS_TOPIC, KafkaConfig.ORDERS_DLT_TOPIC));
    }

    @AfterEach
    void tearDown() {
        consumer.close();
        producer.destroy();
    }

    @Test
    void duplicateEventReservesStockOnlyOnce() {
        int stockBefore = stockOf("KEYBOARD");
        String event = orderCreated("dup-1", 100, "KEYBOARD", 2);

        send("100", event);
        send("100", event);
        // Same key -> same partition -> processed after the two above. Once its result
        // arrives we know the duplicate has been handled too.
        send("100", orderCreated("marker-1", 100, "MOUSE", 1));

        List<ConsumerRecord<String, String>> results = pollUntil(KafkaConfig.STOCK_RESULTS_TOPIC, "100", 2);

        assertThat(results).hasSize(2);
        assertThat(results).allSatisfy(r -> assertThat(r.value()).contains("\"approved\":true"));
        assertThat(stockOf("KEYBOARD")).isEqualTo(stockBefore - 2);
    }

    @Test
    void malformedJsonGoesStraightToDeadLetterTopic() {
        send("200", "this is not json");

        List<ConsumerRecord<String, String>> dead = pollUntil(KafkaConfig.ORDERS_DLT_TOPIC, "200", 1);

        assertThat(dead).singleElement().satisfies(r -> assertThat(r.value()).isEqualTo("this is not json"));
    }

    @Test
    void failingEventIsRetriedThenDeadLettered() {
        String event = orderCreated("bad-qty-1", 300, "KEYBOARD", -1);
        send("300", event);

        List<ConsumerRecord<String, String>> dead = pollUntil(KafkaConfig.ORDERS_DLT_TOPIC, "300", 1);

        assertThat(dead).singleElement().satisfies(r -> {
            assertThat(r.value()).contains("bad-qty-1");
            assertThat(new String(r.headers().lastHeader("kafka_dlt-exception-message").value()))
                    .contains("Quantity must be positive");
        });
    }

    private void send(String key, String value) {
        producer.send(new ProducerRecord<>(KafkaConfig.ORDERS_TOPIC, key, value)).join();
    }

    /**
     * Polls until {@code expected} records with the given key have arrived on the topic, or 20 seconds pass.
     * Filtering by key keeps the tests independent: each one uses its own order id as key.
     */
    private List<ConsumerRecord<String, String>> pollUntil(String topic, String key, int expected) {
        List<ConsumerRecord<String, String>> received = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 20_000;
        while (received.size() < expected && System.currentTimeMillis() < deadline) {
            collect(consumer.poll(Duration.ofMillis(500)).records(topic), key, received);
        }
        // Give a late (unexpected) extra record a moment to show up before asserting.
        collect(consumer.poll(Duration.ofSeconds(1)).records(topic), key, received);
        return received;
    }

    private static void collect(Iterable<ConsumerRecord<String, String>> records, String key,
                                List<ConsumerRecord<String, String>> into) {
        records.forEach(r -> {
            if (key.equals(r.key())) {
                into.add(r);
            }
        });
    }

    private int stockOf(String productId) {
        return productRepository.findById(productId).orElseThrow().getStock();
    }

    private static String orderCreated(String eventId, long orderId, String productId, int quantity) {
        return """
                {"eventId":"%s","orderId":%d,"productId":"%s","quantity":%d}"""
                .formatted(eventId, orderId, productId, quantity);
    }
}
