package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.OrderCreatedEvent;
import com.ardazeybek.inventory.event.StockResultEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class InventoryServiceTest {

    private ProductRepository productRepository;
    private ProcessedEventRepository processedEventRepository;
    private InventoryService inventoryService;

    @BeforeEach
    void setUp() {
        productRepository = mock(ProductRepository.class);
        processedEventRepository = mock(ProcessedEventRepository.class);
        inventoryService = new InventoryService(productRepository, processedEventRepository);
    }

    @Test
    void approvesAndReservesStockWhenEnoughIsAvailable() {
        Product keyboard = new Product("KEYBOARD", 10);
        when(productRepository.findForUpdate("KEYBOARD")).thenReturn(Optional.of(keyboard));

        StockResultEvent result = inventoryService.reserveStock(event("e-1", "KEYBOARD", 3));

        assertThat(result).isEqualTo(StockResultEvent.approved(1L));
        assertThat(keyboard.getStock()).isEqualTo(7);
        verify(processedEventRepository).save(any(ProcessedEvent.class));
    }

    @Test
    void rejectsWhenStockIsInsufficient() {
        Product monitor = new Product("MONITOR", 1);
        when(productRepository.findForUpdate("MONITOR")).thenReturn(Optional.of(monitor));

        StockResultEvent result = inventoryService.reserveStock(event("e-2", "MONITOR", 2));

        assertThat(result).isEqualTo(StockResultEvent.rejected(1L, "Insufficient stock"));
        assertThat(monitor.getStock()).isEqualTo(1);
    }

    @Test
    void rejectsUnknownProduct() {
        when(productRepository.findForUpdate("LAPTOP")).thenReturn(Optional.empty());

        StockResultEvent result = inventoryService.reserveStock(event("e-3", "LAPTOP", 1));

        assertThat(result).isEqualTo(StockResultEvent.rejected(1L, "Unknown product"));
    }

    @Test
    void returnsTheStoredResultForAnEventThatWasAlreadyProcessed() {
        var stored = new ProcessedEvent("e-4", StockResultEvent.rejected(1L, "Insufficient stock"));
        when(processedEventRepository.findById("e-4")).thenReturn(Optional.of(stored));

        StockResultEvent result = inventoryService.reserveStock(event("e-4", "KEYBOARD", 1));

        assertThat(result).isEqualTo(StockResultEvent.rejected(1L, "Insufficient stock"));
        verifyNoInteractions(productRepository);
        verify(processedEventRepository, never()).save(any());
    }

    @Test
    void throwsOnNonPositiveQuantitySoTheErrorHandlerCanRetryAndDeadLetterIt() {
        assertThatThrownBy(() -> inventoryService.reserveStock(event("e-5", "KEYBOARD", 0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static OrderCreatedEvent event(String eventId, String productId, int quantity) {
        return new OrderCreatedEvent(eventId, 1L, productId, quantity);
    }
}
