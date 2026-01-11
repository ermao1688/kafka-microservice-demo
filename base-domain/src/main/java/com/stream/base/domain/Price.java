package com.stream.base.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.time.Instant;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Price {
    private Long productId;
    private Long priceVersion;          // Versioning for snapshots
    private BigDecimal originalPrice;   // Base price
    private PriceType priceType;        // ORIGINAL, DISCOUNTED, MARKDOWN
    private BigDecimal discountPercentage; // For DISCOUNTED (e.g., 0.20 = 20% off)
    private BigDecimal markdownPrice;   // For MARKDOWN (explicit new price)
    private BigDecimal effectivePrice;  // Calculated final price
    private Instant effectiveFrom;
    private Instant effectiveTo;
    private String createdBy;
    private Instant createdAt;
}

