package com.ardazeybek.order.event;

/** Consumed from the "stock-results" topic. Mirrors the JSON published by inventory-service. */
public record StockResultEvent(Long orderId, boolean approved, String reason) {
}
