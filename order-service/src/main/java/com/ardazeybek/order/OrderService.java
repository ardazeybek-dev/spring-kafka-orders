package com.ardazeybek.order;

import com.ardazeybek.order.event.OrderCreatedEvent;
import com.ardazeybek.order.event.StockResultEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    public OrderService(OrderRepository orderRepository, KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate) {
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    public Order createOrder(String productId, int quantity) {
        Order order = orderRepository.save(new Order(productId, quantity));

        var event = new OrderCreatedEvent(UUID.randomUUID().toString(), order.getId(), productId, quantity);
        // Key = orderId: every event of the same order lands on the same partition, so they stay in order.
        kafkaTemplate.send(KafkaConfig.ORDERS_TOPIC, String.valueOf(order.getId()), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish OrderCreated for order {}", order.getId(), ex);
                    } else {
                        log.info("Published OrderCreated for order {} to partition {} offset {}",
                                order.getId(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
        return order;
    }

    /**
     * Setting a final status is naturally idempotent: applying the same result twice leaves the
     * order in the same state, so this side needs no processed-event bookkeeping.
     */
    @Transactional
    public void applyStockResult(StockResultEvent result) {
        orderRepository.findById(result.orderId()).ifPresentOrElse(order -> {
            if (result.approved()) {
                order.confirm();
            } else {
                order.reject(result.reason());
            }
            log.info("Order {} is now {}", order.getId(), order.getStatus());
        }, () -> log.warn("Stock result for unknown order {}", result.orderId()));
    }

    public Optional<Order> findOrder(Long id) {
        return orderRepository.findById(id);
    }
}
