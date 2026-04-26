package com.kafka.paymentservice.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.paymentservice.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentConsumer {

    private static final String PAYMENT_SUCCESS_TOPIC = "payment-success";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Consumes 'order-created' events from Kafka.
     * Simulates payment processing, updates status to PAID,
     * and publishes a new JSON event to 'payment-success'.
     */
    @KafkaListener(topics = "order-created", groupId = "payment-group")
    public void consumeOrderEvent(String message) {
        try {
            // 1. Deserialize JSON → OrderEvent
            OrderEvent event = objectMapper.readValue(message, OrderEvent.class);
            log.info("💳 [PaymentService] Processing payment for Order ID: {}, Item: {}, Qty: {}",
                    event.getOrderId(), event.getItemName(), event.getQuantity());

            // 2. Simulate payment success — update status
            event.setStatus("PAID");

            // 3. Serialize updated event back to JSON → publish to 'payment-success'
            String updatedJson = objectMapper.writeValueAsString(event);
            kafkaTemplate.send(PAYMENT_SUCCESS_TOPIC, updatedJson);
            log.info("✅ [PaymentService] Payment successful. Published to '{}': {}", PAYMENT_SUCCESS_TOPIC, updatedJson);

        } catch (JsonProcessingException e) {
            log.error("❌ [PaymentService] Failed to process message: {}", e.getMessage());
        }
    }
}
