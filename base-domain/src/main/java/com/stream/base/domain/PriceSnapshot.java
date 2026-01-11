package com.stream.base.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PriceSnapshot {
    private Long priceVersion;
    private BigDecimal effectivePrice;
    private PriceType priceType;
    private Long snapshotTimestamp;
}

