package com.kafka.orderservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * OrderEvent is the JSON payload sent over Kafka.
 * All three services share the same structure.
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
