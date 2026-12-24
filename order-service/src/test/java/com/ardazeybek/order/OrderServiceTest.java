package com.ardazeybek.order;

import com.ardazeybek.order.event.OrderCreatedEvent;
import com.ardazeybek.order.event.StockResultEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderServiceTest {

    private OrderRepository orderRepository;
    private OutboxRepository outboxRepository;
    private OrderService orderService;

    @BeforeEach
    void setUp() {
        orderRepository = mock(OrderRepository.class);
        outboxRepository = mock(OutboxRepository.class);
        orderService = new OrderService(orderRepository, outboxRepository, new ObjectMapper());
    }

    @Test
    void createOrderSavesItAsPendingWithAnOutboxMessageKeyedByOrderId() throws Exception {
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> {
            Order saved = inv.getArgument(0);
            ReflectionTestUtils.setField(saved, "id", 42L);
            return saved;
        });

        Order order = orderService.createOrder("KEYBOARD", 2);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        ArgumentCaptor<OutboxMessage> message = ArgumentCaptor.forClass(OutboxMessage.class);
        verify(outboxRepository).save(message.capture());
        assertThat(message.getValue().getTopic()).isEqualTo("orders");
        assertThat(message.getValue().getMessageKey()).isEqualTo("42");
        var event = new ObjectMapper().readValue(message.getValue().getPayload(), OrderCreatedEvent.class);
        assertThat(event.orderId()).isEqualTo(42L);
        assertThat(event.productId()).isEqualTo("KEYBOARD");
        assertThat(event.quantity()).isEqualTo(2);
        assertThat(event.eventId()).isNotBlank();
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
