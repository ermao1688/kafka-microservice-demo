package com.stream.base.domain;

import lombok.Data;
import java.math.BigDecimal;

@Data
public class Order {
    private Long id;
    private Long customerId;
    private Long productId;
    private int productCount;
    
    // DEPRECATED: Use priceSnapshot.effectivePrice instead
    @Deprecated
    private int price;
    
    // NEW: Snapshot of price at order creation time
    private PriceSnapshot priceSnapshot;
    
    // NEW: Total order amount (effectivePrice * productCount)
    private BigDecimal totalAmount;
    
    private String status;
    private String source;

    public Order() {
    }

    public Order(Long id, Long customerId, Long productId, String status) {
        this.id = id;
        this.customerId = customerId;
        this.productId = productId;
        this.status = status;
    }

    public Order(Long id, Long customerId, Long productId, int productCount, int price) {
        this.id = id;
        this.customerId = customerId;
        this.productId = productId;
        this.productCount = productCount;
        this.price = price;
    }
    
    // NEW: Constructor with price snapshot
    public Order(Long id, Long customerId, Long productId, int productCount, PriceSnapshot priceSnapshot) {
        this.id = id;
        this.customerId = customerId;
        this.productId = productId;
        this.productCount = productCount;
        this.priceSnapshot = priceSnapshot;
        if (priceSnapshot != null && priceSnapshot.getEffectivePrice() != null) {
            this.totalAmount = priceSnapshot.getEffectivePrice().multiply(BigDecimal.valueOf(productCount));
        }
    }
}
