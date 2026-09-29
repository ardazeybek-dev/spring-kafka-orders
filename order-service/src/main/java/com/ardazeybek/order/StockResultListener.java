package com.ardazeybek.order;

import com.ardazeybek.order.event.StockResultEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class StockResultListener {

    private final OrderService orderService;

    public StockResultListener(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(topics = KafkaConfig.STOCK_RESULTS_TOPIC)
    public void onStockResult(StockResultEvent event) {
        orderService.applyStockResult(event);
    }
}
