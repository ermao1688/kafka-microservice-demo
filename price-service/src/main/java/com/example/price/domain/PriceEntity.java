package com.example.price.domain;

import com.stream.base.domain.PriceType;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(name = "prices")
public class PriceEntity {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    private Long productId;
    private Long priceVersion;
    private BigDecimal originalPrice;
    
    @Enumerated(EnumType.STRING)
    private PriceType priceType;
    
    private BigDecimal discountPercentage;
    private BigDecimal markdownPrice;
    private BigDecimal effectivePrice;
    private Instant effectiveFrom;
    private Instant effectiveTo;
    private String createdBy;
    private Instant createdAt;
}

