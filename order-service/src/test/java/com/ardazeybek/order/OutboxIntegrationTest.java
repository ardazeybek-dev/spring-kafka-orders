package com.ardazeybek.order;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

/** The service starts without a broker here; one test starts a broker later. */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:outbox-test",
        "spring.kafka.bootstrap-servers=localhost:1",
        "spring.kafka.admin.auto-create=false"})
@DirtiesContext
class OutboxIntegrationTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private DefaultKafkaProducerFactory<?, ?> producerFactory;

    @MockitoSpyBean
    private OutboxRepository outboxRepository;

    @Test
    void anOrderPlacedWhileKafkaIsDownIsPublishedOnceItIsBack() throws Exception {
        long start = System.nanoTime();
        Order order = orderService.createOrder("KEYBOARD", 2);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).as("does not wait for Kafka")
                .isLessThan(Duration.ofSeconds(2));
        Thread.sleep(1_000);
        assertThat(outboxRepository.count()).isEqualTo(1);

        EmbeddedKafkaBroker broker = new EmbeddedKafkaKraftBroker(1, 3, "orders", "stock-results");
        broker.afterPropertiesSet();
        // The embedded broker cannot listen on a port of our choice, so point the producer at it.
        producerFactory.updateConfigs(Map.of("bootstrap.servers", broker.getBrokersAsString()));
        producerFactory.reset();
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps("outbox-test", "false", broker),
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of("orders"));
            var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(30));
            assertThat(records.count()).isEqualTo(1);
            assertThat(records.iterator().next().key()).isEqualTo(String.valueOf(order.getId()));

            long deadline = System.currentTimeMillis() + 10_000;
            while (outboxRepository.count() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            assertThat(outboxRepository.count()).isZero();
        } finally {
            broker.destroy();
        }
    }

    @Test
    void anOrderWhoseEventCannotBeSavedIsNotSavedEither() {
        long before = orderRepository.count();
        doThrow(new DataIntegrityViolationException("outbox")).when(outboxRepository).save(any());

        assertThatThrownBy(() -> orderService.createOrder("KEYBOARD", 1))
                .isInstanceOf(DataIntegrityViolationException.class);
        reset(outboxRepository);

        assertThat(orderRepository.count()).isEqualTo(before);
    }
}
