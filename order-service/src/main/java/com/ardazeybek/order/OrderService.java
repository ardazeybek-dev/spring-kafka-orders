package com.ardazeybek.order;

import com.ardazeybek.order.event.OrderCreatedEvent;
import com.ardazeybek.order.event.StockResultEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.UncheckedIOException;
import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderService(OrderRepository orderRepository, OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Saves the order and the event about it in one transaction, so there is never an order without
     * its event. {@link OutboxPublisher} sends the event, also when Kafka is down right now.
     */
    @Transactional
    public Order createOrder(String productId, int quantity) {
        Order order = orderRepository.save(new Order(productId, quantity));
        var event = new OrderCreatedEvent(UUID.randomUUID().toString(), order.getId(), productId, quantity);
        // Key = orderId: every event of the same order lands on the same partition, so they stay in order.
        outboxRepository.save(new OutboxMessage(KafkaConfig.ORDERS_TOPIC, String.valueOf(order.getId()), toJson(event)));
        return order;
    }

    private String toJson(OrderCreatedEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new UncheckedIOException(ex);
        }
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
