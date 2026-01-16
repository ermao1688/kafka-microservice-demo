package com.example.delivery.service;

import com.example.delivery.domain.DeliveryEntity;
import com.example.delivery.repository.DeliveryRepository;
import com.stream.base.domain.Delivery;
import com.stream.base.domain.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

@Service
public class DeliveryManageService {
    private static final Logger LOG = LoggerFactory.getLogger(DeliveryManageService.class);
    private static final BigDecimal STANDARD_DELIVERY_COST = BigDecimal.valueOf(9.99);
    
    private final DeliveryRepository deliveryRepository;
    
    public DeliveryManageService(DeliveryRepository deliveryRepository) {
        this.deliveryRepository = deliveryRepository;
    }
    
    @Caching(evict = {
        @CacheEvict(value = "deliveryByOrder", key = "#order.id"),
        @CacheEvict(value = "allDeliveries", allEntries = true)
    })
    public Delivery createDelivery(Order order) {
        // Check if delivery already exists
        Optional<DeliveryEntity> existing = deliveryRepository.findByOrderId(order.getId());
        if (existing.isPresent()) {
            LOG.warn("Delivery already exists for order {}", order.getId());
            return toDelivery(existing.get());
        }
        
        DeliveryEntity delivery = new DeliveryEntity();
        delivery.setOrderId(order.getId());
        delivery.setCustomerId(order.getCustomerId());
        delivery.setDeliveryCost(STANDARD_DELIVERY_COST);
        delivery.setDeliveryAddress("Customer Address " + order.getCustomerId()); // Mock address
        delivery.setStatus("PENDING");
        delivery.setEstimatedDeliveryTime(Instant.now().plusSeconds(172800).toEpochMilli()); // 2 days
        delivery.setCreatedAt(Instant.now().toEpochMilli());
        
        DeliveryEntity saved = deliveryRepository.save(delivery);
        LOG.info("Created delivery {} for order {} with cost {}", 
                 saved.getId(), order.getId(), STANDARD_DELIVERY_COST);
        
        return toDelivery(saved);
    }
    
    @Cacheable(value = "allDeliveries", unless = "#result == null || #result.isEmpty()")
    public List<Delivery> getAllDeliveries() {
        LOG.info("Cache MISS - Fetching all deliveries from DB");
        return deliveryRepository.findAll().stream()
            .map(this::toDelivery)
            .collect(Collectors.toList());
    }
    
    public Optional<Delivery> getDeliveryById(Long id) {
        return deliveryRepository.findById(id).map(this::toDelivery);
    }
    
    @Cacheable(value = "deliveryByOrder", key = "#orderId", unless = "#result == null || !#result.isPresent()")
    public Optional<Delivery> getDeliveryByOrderId(Long orderId) {
        LOG.info("Cache MISS - Fetching delivery for order {} from DB", orderId);
        return deliveryRepository.findByOrderId(orderId).map(this::toDelivery);
    }
    
    @Caching(evict = {
        @CacheEvict(value = "deliveryByOrder", allEntries = true),
        @CacheEvict(value = "allDeliveries", allEntries = true)
    })
    public Delivery updateStatus(Long id, String newStatus) {
        DeliveryEntity delivery = deliveryRepository.findById(id)
            .orElseThrow(() -> new RuntimeException("Delivery not found: " + id));
        
        delivery.setStatus(newStatus);
        DeliveryEntity saved = deliveryRepository.save(delivery);
        
        LOG.info("Updated delivery {} status to {} and invalidated caches", id, newStatus);
        return toDelivery(saved);
    }
    
    private Delivery toDelivery(DeliveryEntity entity) {
        return new Delivery(
            entity.getId(),
            entity.getOrderId(),
            entity.getCustomerId(),
            entity.getDeliveryCost(),
            entity.getDeliveryAddress(),
            entity.getStatus(),
            entity.getEstimatedDeliveryTime(),
            entity.getCreatedAt()
        );
    }
}

