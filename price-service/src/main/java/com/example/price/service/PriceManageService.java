package com.example.price.service;

import com.example.price.domain.PriceEntity;
import com.example.price.repository.PriceRepository;
import com.stream.base.domain.Price;
import com.stream.base.domain.PriceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
public class PriceManageService {
    private static final Logger LOG = LoggerFactory.getLogger(PriceManageService.class);
    
    private final PriceRepository priceRepository;
    private final KafkaTemplate<Long, Price> kafkaTemplate;
    private final RedisTemplate<String, Object> redisTemplate;
    
    public PriceManageService(PriceRepository priceRepository, 
                             KafkaTemplate<Long, Price> kafkaTemplate,
                             RedisTemplate<String, Object> redisTemplate) {
        this.priceRepository = priceRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
    }
    
    /**
     * Get current price with caching - most frequently accessed operation
     * Cache key: currentPrice::productId
     */
    @Cacheable(value = "currentPrice", key = "#productId", unless = "#result == null")
    public Price getCurrentPrice(Long productId) {
        LOG.info("Cache MISS - Fetching current price from DB for product: {}", productId);
        PriceEntity entity = priceRepository.findCurrentPriceByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Price not found for product: " + productId));
        return toPrice(entity);
    }
    
    /**
     * Get all current prices with caching
     */
    @Cacheable(value = "allPrices", unless = "#result == null || #result.isEmpty()")
    public List<Price> getAllPrices() {
        LOG.info("Cache MISS - Fetching all prices from DB");
        return priceRepository.findAll().stream()
            .filter(p -> p.getEffectiveTo() == null)
            .map(this::toPrice)
            .collect(Collectors.toList());
    }
    
    /**
     * Get price history with caching
     */
    @Cacheable(value = "priceHistory", key = "#productId", unless = "#result == null || #result.isEmpty()")
    public List<Price> getPriceHistory(Long productId) {
        LOG.info("Cache MISS - Fetching price history from DB for product: {}", productId);
        return priceRepository.findByProductIdOrderByCreatedAtDesc(productId).stream()
            .map(this::toPrice)
            .collect(Collectors.toList());
    }
    
    /**
     * Update price and invalidate caches
     */
    @Transactional
    @Caching(evict = {
        @CacheEvict(value = "currentPrice", key = "#productId"),
        @CacheEvict(value = "allPrices", allEntries = true),
        @CacheEvict(value = "priceHistory", key = "#productId")
    })
    public Price updateOriginalPrice(Long productId, BigDecimal newPrice) {
        PriceEntity newPriceEntity = createNewVersion(productId, PriceType.ORIGINAL);
        newPriceEntity.setOriginalPrice(newPrice);
        newPriceEntity.setEffectivePrice(newPrice);
        
        PriceEntity saved = priceRepository.save(newPriceEntity);
        Price price = toPrice(saved);
        
        // Proactively warm cache with new value
        warmCache(productId, price);
        
        publishPriceUpdate(price);
        LOG.info("Updated original price for product {} to {} and invalidated caches", productId, newPrice);
        return price;
    }
    
    @Transactional
    @Caching(evict = {
        @CacheEvict(value = "currentPrice", key = "#productId"),
        @CacheEvict(value = "allPrices", allEntries = true),
        @CacheEvict(value = "priceHistory", key = "#productId")
    })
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
        
        warmCache(productId, price);
        publishPriceUpdate(price);
        
        LOG.info("Applied {}% discount for product {} - new price: {}", 
                 discountPercentage.multiply(BigDecimal.valueOf(100)), productId, discountedPrice);
        return price;
    }
    
    @Transactional
    @Caching(evict = {
        @CacheEvict(value = "currentPrice", key = "#productId"),
        @CacheEvict(value = "allPrices", allEntries = true),
        @CacheEvict(value = "priceHistory", key = "#productId")
    })
    public Price applyMarkdown(Long productId, BigDecimal markdownPrice) {
        PriceEntity current = priceRepository.findCurrentPriceByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Price not found for product: " + productId));
        
        PriceEntity newPriceEntity = createNewVersion(productId, PriceType.MARKDOWN);
        newPriceEntity.setOriginalPrice(current.getOriginalPrice());
        newPriceEntity.setMarkdownPrice(markdownPrice);
        newPriceEntity.setEffectivePrice(markdownPrice);
        
        PriceEntity saved = priceRepository.save(newPriceEntity);
        Price price = toPrice(saved);
        
        warmCache(productId, price);
        publishPriceUpdate(price);
        
        LOG.info("Applied markdown for product {} - new price: {}", productId, markdownPrice);
        return price;
    }
    
    @Transactional
    @Caching(evict = {
        @CacheEvict(value = "currentPrice", key = "#productId"),
        @CacheEvict(value = "allPrices", allEntries = true),
        @CacheEvict(value = "priceHistory", key = "#productId")
    })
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
        
        warmCache(productId, price);
        publishPriceUpdate(price);
        
        LOG.info("Reverted product {} to original price: {}", productId, current.getOriginalPrice());
        return price;
    }
    
    /**
     * Cache warming strategy - proactively populate cache after write
     */
    private void warmCache(Long productId, Price price) {
        try {
            String cacheKey = "currentPrice::" + productId;
            redisTemplate.opsForValue().set(cacheKey, price, 2, TimeUnit.MINUTES);
            LOG.debug("Warmed cache for product: {}", productId);
        } catch (Exception e) {
            LOG.warn("Failed to warm cache for product {}: {}", productId, e.getMessage());
        }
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

