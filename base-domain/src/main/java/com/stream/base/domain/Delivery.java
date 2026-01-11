package com.stream.base.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Delivery {
    private Long id;
    private Long orderId;
    private Long customerId;
    private BigDecimal deliveryCost;
    private String deliveryAddress;
    private String status; // PENDING, DISPATCHED, DELIVERED
    private Long estimatedDeliveryTime;
    private Long createdAt;
}

