package com.stream.stock.service;

import com.stream.base.domain.Order;
import com.stream.base.domain.OrderDLQWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class DLQRetryService {
    
    private static final Logger LOG = LoggerFactory.getLogger(DLQRetryService.class);
    private static final int MAX_RETRY_COUNT = 3;
    
    private final KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate;
    private final OrderManageService orderManageService;
    
    public DLQRetryService(KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate, 
                          OrderManageService orderManageService) {
        this.kafkaTemplate = kafkaTemplate;
        this.orderManageService = orderManageService;
    }
    
    @KafkaListener(id = "stock-dlq", topics = "orders.stock.DLQ", groupId = "stock-dlq-retry")
    public void processDLQ(OrderDLQWrapper wrapper) {
        LOG.info("Processing DLQ message: Order ID {} - Retry count: {}", 
                 wrapper.getOriginalOrder().getId(), 
                 wrapper.getRetryCount());
        
        if (wrapper.getRetryCount() >= MAX_RETRY_COUNT) {
            LOG.error("Max retries exceeded for order {}, moving to permanent DLQ", 
                     wrapper.getOriginalOrder().getId());
            // Send to permanent DLQ or alert system
            return;
        }
        
        try {
            // Wait before retry (exponential backoff)
            Thread.sleep((long) Math.pow(2, wrapper.getRetryCount()) * 1000);
            
            // Retry processing
            Order order = wrapper.getOriginalOrder();
            if ("NEW".equals(order.getStatus())) {
                orderManageService.reserve(order);
            } else {
                orderManageService.confirm(order);
            }
            
            LOG.info("Successfully reprocessed order {} from DLQ", order.getId());
            
        } catch (Exception ex) {
            LOG.error("Retry failed to process order {} in processDLQ(): {}", 
                     wrapper.getOriginalOrder().getId(), ex.getMessage());
            
            // Increment retry count and send back to DLQ
            wrapper.setRetryCount(wrapper.getRetryCount() + 1);
            wrapper.setErrorMessage(ex.getMessage());
            wrapper.setTimestamp(System.currentTimeMillis());
            
            kafkaTemplate.send("orders.stock.DLQ", 
                             wrapper.getOriginalOrder().getId(), 
                             wrapper);
        }
    }
}

