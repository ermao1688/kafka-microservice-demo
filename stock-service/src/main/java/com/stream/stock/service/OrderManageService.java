package com.stream.stock.service;

import com.stream.base.domain.Order;
import com.stream.stock.domain.Product;
import com.stream.stock.repository.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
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

    public void reserve(Order order) {
        Product product = productRepository.findById(order.getProductId()).orElseThrow();
        LOG.info("Found in reserve(): {}", product);
        if (order.getStatus().equals("NEW")) {
            if (order.getProductCount() < product.getAvailableItems()) {
                product.setReservedItems(product.getReservedItems() + order.getProductCount());
                product.setAvailableItems(product.getAvailableItems() - order.getProductCount());
                order.setStatus("ACCEPT");
                productRepository.save(product);
            }
        }
        kafkaTemplate.send("stock-orders", order.getId(), order);
        LOG.info("Sent in reserve(): {}", order);
    }

    public void confirm(Order order) {
        Product product = productRepository.findById(order.getProductId()).orElseThrow();
        LOG.info("Found in confirm(): {}", product);
        if (order.getStatus().equals("CONFIRMED")) {
            product.setReservedItems(product.getReservedItems() - order.getProductCount());
            productRepository.save(product);
        } else if (order.getStatus().equals("ROLLBACK") && !order.getSource().equals(SOURCE)) {
            product.setReservedItems(product.getReservedItems() - order.getProductCount());
            product.setAvailableItems(product.getAvailableItems() + order.getProductCount());
            productRepository.save(product);
        }
    }
}
