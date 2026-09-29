package com.ardazeybek.order.event;

/**
 * Published to the "orders" topic when an order is placed.
 * eventId is unique per event so consumers can detect redeliveries.
 */
public record OrderCreatedEvent(String eventId, Long orderId, String productId, int quantity) {
}
