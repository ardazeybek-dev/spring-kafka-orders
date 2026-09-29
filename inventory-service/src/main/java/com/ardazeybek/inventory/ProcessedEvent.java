package com.ardazeybek.inventory;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

/** Remembers which events have already changed stock, so a redelivered event is not applied twice. */
@Entity
public class ProcessedEvent {

    @Id
    private String eventId;

    private Instant processedAt;

    protected ProcessedEvent() {
    }

    public ProcessedEvent(String eventId) {
        this.eventId = eventId;
        this.processedAt = Instant.now();
    }

    public String getEventId() {
        return eventId;
    }
}
