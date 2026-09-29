package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.StockResultEvent;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

/**
 * Remembers which events have already changed stock, together with the result that was decided.
 * A redelivered event is answered from here instead of touching the stock again.
 */
@Entity
public class ProcessedEvent {

    @Id
    private String eventId;

    private Long orderId;

    private boolean approved;

    private String reason;

    private Instant processedAt;

    protected ProcessedEvent() {
    }

    public ProcessedEvent(String eventId, StockResultEvent result) {
        this.eventId = eventId;
        this.orderId = result.orderId();
        this.approved = result.approved();
        this.reason = result.reason();
        this.processedAt = Instant.now();
    }

    public StockResultEvent toResult() {
        return new StockResultEvent(orderId, approved, reason);
    }

    public String getEventId() {
        return eventId;
    }
}
