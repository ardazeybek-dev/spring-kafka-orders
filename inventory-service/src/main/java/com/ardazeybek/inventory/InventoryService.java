package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.OrderCreatedEvent;
import com.ardazeybek.inventory.event.StockResultEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

@Service
public class InventoryService {

    private final ProductRepository productRepository;
    private final ProcessedEventRepository processedEventRepository;

    public InventoryService(ProductRepository productRepository, ProcessedEventRepository processedEventRepository) {
        this.productRepository = productRepository;
        this.processedEventRepository = processedEventRepository;
    }

    /**
     * Reserves stock for the order. Returns empty if this event was already processed.
     * The stock change and the processed-event row are saved in the same transaction,
     * so either both happen or neither does.
     */
    @Transactional
    public Optional<StockResultEvent> reserveStock(OrderCreatedEvent event) {
        if (event.quantity() <= 0) {
            throw new IllegalArgumentException("Quantity must be positive, got " + event.quantity());
        }
        if (processedEventRepository.existsById(event.eventId())) {
            return Optional.empty();
        }
        processedEventRepository.save(new ProcessedEvent(event.eventId()));

        StockResultEvent result = productRepository.findById(event.productId())
                .map(product -> product.reserve(event.quantity())
                        ? StockResultEvent.approved(event.orderId())
                        : StockResultEvent.rejected(event.orderId(), "Insufficient stock"))
                .orElseGet(() -> StockResultEvent.rejected(event.orderId(), "Unknown product"));
        return Optional.of(result);
    }
}
