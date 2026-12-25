package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.OrderCreatedEvent;
import com.ardazeybek.inventory.event.StockResultEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OrderEventListenerTest {

    private static final OrderCreatedEvent EVENT = new OrderCreatedEvent("e-1", 7L, "KEYBOARD", 1);
    private static final StockResultEvent RESULT = StockResultEvent.approved(7L);

    private KafkaTemplate<String, StockResultEvent> kafkaTemplate;
    private OrderEventListener listener;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        InventoryService inventoryService = mock(InventoryService.class);
        when(inventoryService.reserveStock(EVENT)).thenReturn(RESULT);
        kafkaTemplate = mock(KafkaTemplate.class);
        listener = new OrderEventListener(inventoryService, kafkaTemplate);
    }

    /** Returning normally commits the offset; the order would then stay PENDING forever. */
    @Test
    void aResultThatWasNotDeliveredFailsTheRecordSoItIsRetried() {
        when(kafkaTemplate.send(KafkaConfig.STOCK_RESULTS_TOPIC, "7", RESULT))
                .thenReturn(CompletableFuture.failedFuture(new KafkaException("broker is down")));

        assertThatThrownBy(() -> listener.onOrderCreated(EVENT)).hasRootCauseMessage("broker is down");
    }

    @Test
    void aDeliveredResultCompletesTheRecord() {
        when(kafkaTemplate.send(KafkaConfig.STOCK_RESULTS_TOPIC, "7", RESULT))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThatCode(() -> listener.onOrderCreated(EVENT)).doesNotThrowAnyException();
    }
}
