package com.kafka.deliveryservice.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.deliveryservice.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class DeliveryConsumer {

    private final ObjectMapper objectMapper;

    /**
     * Consumes 'payment-success' events from Kafka.
     * Logs the delivery and marks status as DELIVERED.
     */
    @KafkaListener(topics = "payment-success", groupId = "delivery-group")
    public void consumePaymentEvent(String message) {
        try {
            // 1. Deserialize JSON → OrderEvent
            OrderEvent event = objectMapper.readValue(message, OrderEvent.class);

            // 2. Update status to DELIVERED
            event.setStatus("DELIVERED");

            log.info("🚚 [DeliveryService] Order Delivered! → Order ID: {}, Item: '{}', Qty: {}, Status: {}",
                    event.getOrderId(),
                    event.getItemName(),
                    event.getQuantity(),
                    event.getStatus());

        } catch (JsonProcessingException e) {
            log.error("❌ [DeliveryService] Failed to process message: {}", e.getMessage());
        }
    }
}
