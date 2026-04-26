package com.kafka.paymentservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * OrderEvent is the shared JSON payload exchanged over Kafka.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private Long orderId;
    private String itemName;
    private int quantity;
    private String status; // CREATED | PAID | DELIVERED
}
