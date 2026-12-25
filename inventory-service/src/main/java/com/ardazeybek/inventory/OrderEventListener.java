package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.OrderCreatedEvent;
import com.ardazeybek.inventory.event.StockResultEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, StockResultEvent> kafkaTemplate;

    public OrderEventListener(InventoryService inventoryService, KafkaTemplate<String, StockResultEvent> kafkaTemplate) {
        this.inventoryService = inventoryService;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = KafkaConfig.ORDERS_TOPIC)
    public void onOrderCreated(OrderCreatedEvent event) {
        log.info("Received {}", event);
        StockResultEvent result = inventoryService.reserveStock(event);
        // Wait for the broker: returning commits the offset, and a result lost after that
        // would leave the order PENDING forever. A failure here makes the record be retried.
        kafkaTemplate.send(KafkaConfig.STOCK_RESULTS_TOPIC, String.valueOf(event.orderId()), result).join();
        log.info("Order {} -> {}", event.orderId(), result.approved() ? "approved" : "rejected: " + result.reason());
    }
}
