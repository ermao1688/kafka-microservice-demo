package com.example.price;

import com.example.price.domain.PriceEntity;
import com.example.price.repository.PriceRepository;
import com.stream.base.domain.PriceType;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.math.BigDecimal;
import java.time.Instant;

@SpringBootApplication
public class PriceApp {
    private static final Logger LOG = LoggerFactory.getLogger(PriceApp.class);

    public static void main(String[] args) {
        SpringApplication.run(PriceApp.class, args);
    }

    @Autowired
    private PriceRepository priceRepository;

    @PostConstruct
    public void initializePrices() {
        // Initialize some sample prices for products 1-10
        for (long i = 1; i <= 10; i++) {
            PriceEntity price = new PriceEntity();
            price.setProductId(i);
            price.setPriceVersion(1L);
            price.setOriginalPrice(BigDecimal.valueOf(100 + (i * 10)));
            price.setPriceType(PriceType.ORIGINAL);
            price.setEffectivePrice(BigDecimal.valueOf(100 + (i * 10)));
            price.setEffectiveFrom(Instant.now());
            price.setCreatedBy("SYSTEM");
            price.setCreatedAt(Instant.now());
            priceRepository.save(price);
            LOG.info("Initialized price for product {}: ${}", i, price.getEffectivePrice());
        }
    }
}

