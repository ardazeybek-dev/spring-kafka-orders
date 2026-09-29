package com.ardazeybek.order;

import com.ardazeybek.order.event.OrderCreatedEvent;
import com.ardazeybek.order.event.StockResultEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderServiceTest {

    private OrderRepository orderRepository;
    private KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;
    private OrderService orderService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        orderRepository = mock(OrderRepository.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        orderService = new OrderService(orderRepository, kafkaTemplate);
    }

    @Test
    void createOrderSavesItAsPendingAndPublishesAnEventKeyedByOrderId() {
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> {
            Order saved = inv.getArgument(0);
            ReflectionTestUtils.setField(saved, "id", 42L);
            return saved;
        });
        when(kafkaTemplate.send(any(String.class), any(String.class), any(OrderCreatedEvent.class)))
                .thenReturn(new CompletableFuture<>());

        Order order = orderService.createOrder("KEYBOARD", 2);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        ArgumentCaptor<OrderCreatedEvent> event = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(kafkaTemplate).send(eq("orders"), eq("42"), event.capture());
        assertThat(event.getValue().orderId()).isEqualTo(42L);
        assertThat(event.getValue().productId()).isEqualTo("KEYBOARD");
        assertThat(event.getValue().quantity()).isEqualTo(2);
        assertThat(event.getValue().eventId()).isNotBlank();
    }

    @Test
    void approvedStockResultConfirmsTheOrder() {
        Order order = new Order("KEYBOARD", 2);
        when(orderRepository.findById(1L)).thenReturn(Optional.of(order));

        orderService.applyStockResult(new StockResultEvent(1L, true, null));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void rejectedStockResultRejectsTheOrderWithTheReason() {
        Order order = new Order("MONITOR", 5);
        when(orderRepository.findById(1L)).thenReturn(Optional.of(order));

        orderService.applyStockResult(new StockResultEvent(1L, false, "Insufficient stock"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.REJECTED);
        assertThat(order.getReason()).isEqualTo("Insufficient stock");
    }

    @Test
    void applyingTheSameResultTwiceLeavesTheSameState() {
        Order order = new Order("KEYBOARD", 1);
        when(orderRepository.findById(1L)).thenReturn(Optional.of(order));
        var result = new StockResultEvent(1L, true, null);

        orderService.applyStockResult(result);
        orderService.applyStockResult(result);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }
}
