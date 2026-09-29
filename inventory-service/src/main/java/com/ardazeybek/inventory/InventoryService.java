package com.ardazeybek.inventory;

import com.ardazeybek.inventory.event.OrderCreatedEvent;
import com.ardazeybek.inventory.event.StockResultEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private final ProductRepository productRepository;

    public InventoryService(ProductRepository productRepository) {
        this.productRepository = productRepository;
    }

    @Transactional
    public StockResultEvent reserveStock(OrderCreatedEvent event) {
        return productRepository.findById(event.productId())
                .map(product -> product.reserve(event.quantity())
                        ? StockResultEvent.approved(event.orderId())
                        : StockResultEvent.rejected(event.orderId(), "Insufficient stock"))
                .orElseGet(() -> StockResultEvent.rejected(event.orderId(), "Unknown product"));
    }
}
