package com.example.price.service;

import com.example.price.domain.PriceEntity;
import com.example.price.repository.PriceRepository;
import com.stream.base.domain.Price;
import com.stream.base.domain.PriceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

@Service
public class PriceManageService {
    private static final Logger LOG = LoggerFactory.getLogger(PriceManageService.class);
    
    private final PriceRepository priceRepository;
    private final KafkaTemplate<Long, Price> kafkaTemplate;
    
    public PriceManageService(PriceRepository priceRepository, 
                             KafkaTemplate<Long, Price> kafkaTemplate) {
        this.priceRepository = priceRepository;
        this.kafkaTemplate = kafkaTemplate;
    }
    
    public Price getCurrentPrice(Long productId) {
        PriceEntity entity = priceRepository.findCurrentPriceByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Price not found for product: " + productId));
        return toPrice(entity);
    }
    
    public List<Price> getAllPrices() {
        return priceRepository.findAll().stream()
            .filter(p -> p.getEffectiveTo() == null)
            .map(this::toPrice)
            .collect(Collectors.toList());
    }
    
    public List<Price> getPriceHistory(Long productId) {
        return priceRepository.findByProductIdOrderByCreatedAtDesc(productId).stream()
            .map(this::toPrice)
            .collect(Collectors.toList());
    }
    
    @Transactional
    public Price updateOriginalPrice(Long productId, BigDecimal newPrice) {
        PriceEntity newPriceEntity = createNewVersion(productId, PriceType.ORIGINAL);
        newPriceEntity.setOriginalPrice(newPrice);
        newPriceEntity.setEffectivePrice(newPrice);
        
        PriceEntity saved = priceRepository.save(newPriceEntity);
        Price price = toPrice(saved);
        
        publishPriceUpdate(price);
        LOG.info("Updated original price for product {} to {}", productId, newPrice);
        return price;
    }
    
    @Transactional
    public Price applyDiscount(Long productId, BigDecimal discountPercentage) {
        PriceEntity current = priceRepository.findCurrentPriceByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Price not found for product: " + productId));
        
        PriceEntity newPriceEntity = createNewVersion(productId, PriceType.DISCOUNTED);
        newPriceEntity.setOriginalPrice(current.getOriginalPrice());
        newPriceEntity.setDiscountPercentage(discountPercentage);
        
        // Calculate: effectivePrice = originalPrice * (1 - discountPercentage)
        BigDecimal discountedPrice = current.getOriginalPrice()
            .multiply(BigDecimal.ONE.subtract(discountPercentage))
            .setScale(2, RoundingMode.HALF_UP);
        newPriceEntity.setEffectivePrice(discountedPrice);
        
        PriceEntity saved = priceRepository.save(newPriceEntity);
        Price price = toPrice(saved);
        
        publishPriceUpdate(price);
        LOG.info("Applied {}% discount for product {} - new price: {}", 
                 discountPercentage.multiply(BigDecimal.valueOf(100)), productId, discountedPrice);
        return price;
    }
    
    @Transactional
    public Price applyMarkdown(Long productId, BigDecimal markdownPrice) {
        PriceEntity current = priceRepository.findCurrentPriceByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Price not found for product: " + productId));
        
        PriceEntity newPriceEntity = createNewVersion(productId, PriceType.MARKDOWN);
        newPriceEntity.setOriginalPrice(current.getOriginalPrice());
        newPriceEntity.setMarkdownPrice(markdownPrice);
        newPriceEntity.setEffectivePrice(markdownPrice);
        
        PriceEntity saved = priceRepository.save(newPriceEntity);
        Price price = toPrice(saved);
        
        publishPriceUpdate(price);
        LOG.info("Applied markdown for product {} - new price: {}", productId, markdownPrice);
        return price;
    }
    
    @Transactional
    public Price revertToOriginal(Long productId) {
        PriceEntity current = priceRepository.findCurrentPriceByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Price not found for product: " + productId));
        
        if (current.getPriceType() == PriceType.ORIGINAL) {
            return toPrice(current);
        }
        
        PriceEntity newPriceEntity = createNewVersion(productId, PriceType.ORIGINAL);
        newPriceEntity.setOriginalPrice(current.getOriginalPrice());
        newPriceEntity.setEffectivePrice(current.getOriginalPrice());
        
        PriceEntity saved = priceRepository.save(newPriceEntity);
        Price price = toPrice(saved);
        
        publishPriceUpdate(price);
        LOG.info("Reverted product {} to original price: {}", productId, current.getOriginalPrice());
        return price;
    }
    
    private PriceEntity createNewVersion(Long productId, PriceType priceType) {
        // Expire current price
        priceRepository.findCurrentPriceByProductId(productId).ifPresent(current -> {
            current.setEffectiveTo(Instant.now());
            priceRepository.save(current);
        });
        
        // Create new version
        Long nextVersion = priceRepository.findMaxVersionByProductId(productId);
        nextVersion = (nextVersion == null) ? 1L : nextVersion + 1;
        
        PriceEntity newPrice = new PriceEntity();
        newPrice.setProductId(productId);
        newPrice.setPriceVersion(nextVersion);
        newPrice.setPriceType(priceType);
        newPrice.setEffectiveFrom(Instant.now());
        newPrice.setCreatedBy("ADMIN");
        newPrice.setCreatedAt(Instant.now());
        
        return newPrice;
    }
    
    private void publishPriceUpdate(Price price) {
        kafkaTemplate.send("price-updates", price.getProductId(), price)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    LOG.info("Published price update to Kafka for product {}", price.getProductId());
                } else {
                    LOG.error("Failed to publish price update for product {}: {}", 
                             price.getProductId(), ex.getMessage());
                }
            });
    }
    
    private Price toPrice(PriceEntity entity) {
        return new Price(
            entity.getProductId(),
            entity.getPriceVersion(),
            entity.getOriginalPrice(),
            entity.getPriceType(),
            entity.getDiscountPercentage(),
            entity.getMarkdownPrice(),
            entity.getEffectivePrice(),
            entity.getEffectiveFrom(),
            entity.getEffectiveTo(),
            entity.getCreatedBy(),
            entity.getCreatedAt()
        );
    }
}

