package com.ardazeybek.order;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Plays the role of inventory-service: reads what order-service publishes and answers on
 * "stock-results" with plain JSON, then checks that the order status follows.
 */
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 3)
@DirtiesContext
class OrderKafkaIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private OrderRepository orderRepository;

    @Test
    void placedOrderIsPublishedAndThenUpdatedFromTheStockResult() throws Exception {
        mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"productId\":\"KEYBOARD\",\"quantity\":2}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("PENDING"));
        Long orderId = orderRepository.findAll().get(0).getId();

        ConsumerRecord<String, String> published = readSingleRecord(KafkaConfig.ORDERS_TOPIC);
        assertThat(published.key()).isEqualTo(String.valueOf(orderId));
        assertThat(published.value())
                .contains("\"orderId\":" + orderId)
                .contains("\"productId\":\"KEYBOARD\"")
                .contains("\"quantity\":2")
                .contains("\"eventId\":");
        assertThat(published.headers().toArray()).as("no Java type headers").isEmpty();

        answer(orderId, "{\"orderId\":%d,\"approved\":false,\"reason\":\"Insufficient stock\"}".formatted(orderId));

        Order order = waitForStatusChange(orderId);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
        assertThat(order.getReason()).isEqualTo("Insufficient stock");
    }

    private ConsumerRecord<String, String> readSingleRecord(String topic) {
        Map<String, Object> props = KafkaTestUtils.consumerProps("order-test", "false", broker);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(topic));
            ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
            assertThat(records.count()).isEqualTo(1);
            return records.iterator().next();
        }
    }

    private void answer(Long orderId, String json) {
        var producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer()));
        producer.send(new ProducerRecord<>(KafkaConfig.STOCK_RESULTS_TOPIC, String.valueOf(orderId), json)).join();
        producer.destroy();
    }

    private Order waitForStatusChange(Long orderId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        Order order = orderRepository.findById(orderId).orElseThrow();
        while (order.getStatus() == OrderStatus.PENDING && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
            order = orderRepository.findById(orderId).orElseThrow();
        }
        return order;
    }
}
