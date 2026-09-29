package com.ardazeybek.inventory.event;

/** Published to the "stock-results" topic once an order has been checked against stock. */
public record StockResultEvent(Long orderId, boolean approved, String reason) {

    public static StockResultEvent approved(Long orderId) {
        return new StockResultEvent(orderId, true, null);
    }

    public static StockResultEvent rejected(Long orderId, String reason) {
        return new StockResultEvent(orderId, false, reason);
    }
}
