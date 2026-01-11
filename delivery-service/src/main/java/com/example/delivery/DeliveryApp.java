package com.example.delivery;

import com.example.delivery.service.DeliveryManageService;
import com.stream.base.domain.Order;
import com.stream.base.domain.OrderDLQWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootApplication
@EnableKafka
public class DeliveryApp {
    private static final Logger LOG = LoggerFactory.getLogger(DeliveryApp.class);

    public static void main(String[] args) {
        SpringApplication.run(DeliveryApp.class, args);
    }

    @Autowired
    private DeliveryManageService deliveryManageService;

    @Autowired
    private KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate;

    // Only listen to confirmed orders
    @KafkaListener(id = "orders", topics = "orders", groupId = "delivery")
    public void onEvent(Order order) {
        LOG.info("Received order in delivery service: {}", order);
        try {
            // Only process CONFIRMED orders
            if ("CONFIRMED".equals(order.getStatus())) {
                deliveryManageService.createDelivery(order);
            } else {
                LOG.info("Skipping order {} with status {}", order.getId(), order.getStatus());
            }
        } catch (Exception e) {
            LOG.error("Failed to process order {} in delivery service: {}", 
                     order.getId(), e.getMessage(), e);
            sendToDLQ(order, e);
        }
    }

    private void sendToDLQ(Order order, Exception e) {
        String dlqTopic = "orders.delivery.DLQ";
        
        OrderDLQWrapper wrapper = new OrderDLQWrapper();
        wrapper.setOriginalOrder(order);
        wrapper.setErrorMessage(e.getMessage());
        wrapper.setErrorClass(e.getClass().getName());
        wrapper.setTimestamp(System.currentTimeMillis());
        wrapper.setRetryCount(0);
        wrapper.setService("delivery");
        wrapper.setOriginalTopic("orders");
        
        kafkaTemplate.send(dlqTopic, order.getId(), wrapper)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    LOG.error("Failed to send to DLQ for order {}: {}", 
                             order.getId(), ex.getMessage(), ex);
                } else {
                    LOG.info("Sent to DLQ for order {}", order.getId());
                }
            });
    }
}

