package com.ardazeybek.inventory.event;

/** Consumed from the "orders" topic. Mirrors the JSON published by order-service. */
public record OrderCreatedEvent(String eventId, Long orderId, String productId, int quantity) {
}
