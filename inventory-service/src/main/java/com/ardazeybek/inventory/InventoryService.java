package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.OrderCreatedEvent;
import com.ardazeybek.inventory.event.StockResultEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final ProductRepository productRepository;
    private final ProcessedEventRepository processedEventRepository;

    public InventoryService(ProductRepository productRepository, ProcessedEventRepository processedEventRepository) {
        this.productRepository = productRepository;
        this.processedEventRepository = processedEventRepository;
    }

    /**
     * Reserves stock for the order and returns the result.
     * The stock change and the processed-event row are saved in the same transaction,
     * so either both happen or neither does. If the event was already processed, the stored
     * result is returned again without touching the stock — so a crash between committing
     * and publishing the result is repaired by the redelivery.
     */
    @Transactional
    public StockResultEvent reserveStock(OrderCreatedEvent event) {
        if (event.quantity() <= 0) {
            throw new IllegalArgumentException("Quantity must be positive, got " + event.quantity());
        }
        var alreadyProcessed = processedEventRepository.findById(event.eventId());
        if (alreadyProcessed.isPresent()) {
            log.info("Duplicate event {}, returning the stored result", event.eventId());
            return alreadyProcessed.get().toResult();
        }

        StockResultEvent result = productRepository.findForUpdate(event.productId())
                .map(product -> product.reserve(event.quantity())
                        ? StockResultEvent.approved(event.orderId())
                        : StockResultEvent.rejected(event.orderId(), "Insufficient stock"))
                .orElseGet(() -> StockResultEvent.rejected(event.orderId(), "Unknown product"));

        processedEventRepository.save(new ProcessedEvent(event.eventId(), result));
        return result;
    }
}
