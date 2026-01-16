package com.stream.stock.service;

import com.stream.base.domain.Order;
import com.stream.stock.domain.Product;
import com.stream.stock.repository.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderManageService {

    private static final String SOURCE = "stock";
    private static final Logger LOG = LoggerFactory.getLogger(OrderManageService.class);
    private ProductRepository productRepository;
    private KafkaTemplate<Long, Order> kafkaTemplate;

    public OrderManageService(ProductRepository productRepository, KafkaTemplate<Long, Order> kafkaTemplate) {
        this.productRepository = productRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Get product with caching - short TTL for inventory freshness
     */
    @Cacheable(value = "productStock", key = "#productId", unless = "#result == null")
    public Product getProduct(Long productId) {
        LOG.info("Cache MISS - Fetching product from DB: {}", productId);
        return productRepository.findById(productId).orElseThrow();
    }

    /**
     * Reserve product inventory - invalidate cache on update
     */
    @CacheEvict(value = "productStock", key = "#order.productId")
    public void reserve(Order order) {
        Product product = productRepository.findById(order.getProductId()).orElseThrow();
        LOG.info("Found in reserve()_1: {}", product);
        if (order.getStatus().equals("NEW")) {
            if (order.getProductCount() < product.getAvailableItems()) {
                product.setReservedItems(product.getReservedItems() + order.getProductCount());
                product.setAvailableItems(product.getAvailableItems() - order.getProductCount());
                order.setStatus("ACCEPT");
                productRepository.save(product);
                LOG.info("Invalidated cache for product: {}", order.getProductId());
            }
        }
        kafkaTemplate.send("stock-orders", order.getId(), order)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    LOG.info("Sent to stock-orders: Order ID {} → partition {} at offset {}", 
                        order.getId(), 
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                }
            });
        LOG.info("Sent in reserve(): {}", order);
        LOG.info("Found in reserve()_2: {}", product);
    }

    /**
     * Confirm or rollback order - invalidate cache on update
     */
    @CacheEvict(value = "productStock", key = "#order.productId")
    public void confirm(Order order) {
        Product product = productRepository.findById(order.getProductId()).orElseThrow();
        LOG.info("Found in confirm()_1: {}", product);
        if (order.getStatus().equals("CONFIRMED")) {
            product.setReservedItems(product.getReservedItems() - order.getProductCount());
            productRepository.save(product);
        } else if (order.getStatus().equals("ROLLBACK") && !order.getSource().equals(SOURCE)) {
            product.setReservedItems(product.getReservedItems() - order.getProductCount());
            product.setAvailableItems(product.getAvailableItems() + order.getProductCount());
            productRepository.save(product);
        }
        LOG.info("Found in confirm()_2: {}", product);
        LOG.info("Invalidated cache for product: {}", order.getProductId());
    }
}
