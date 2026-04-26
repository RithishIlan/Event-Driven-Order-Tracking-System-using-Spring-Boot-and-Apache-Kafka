package com.kafka.orderservice.service;

import com.kafka.orderservice.dto.OrderEvent;
import com.kafka.orderservice.kafka.OrderProducer;
import com.kafka.orderservice.model.Order;
import com.kafka.orderservice.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderProducer orderProducer;

    public Order createOrder(Order order) {
        // 1. Save order with CREATED status
        order.setStatus("CREATED");
        Order savedOrder = orderRepository.save(order);
        log.info("✅ [OrderService] Order saved with id={}, status=CREATED", savedOrder.getId());

        // 2. Build JSON event and publish to Kafka
        OrderEvent event = new OrderEvent(
                savedOrder.getId(),
                savedOrder.getItemName(),
                savedOrder.getQuantity(),
                savedOrder.getStatus()
        );
        orderProducer.sendOrderEvent(event);

        return savedOrder;
    }
}
