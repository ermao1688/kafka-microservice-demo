package com.example.payment.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import com.stream.base.domain.Order;
import com.stream.base.domain.OrderDLQWrapper;

@Service
public class DLQRetryService {

    private static final Logger LOG = LoggerFactory.getLogger(DLQRetryService.class);

    private static final String DLQ_TOPIC = "orders.payment.DLQ";

    private static final int MAX_RETRIES = 3;

    private final KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate;

    private final OrderManageService orderManageService;

    public DLQRetryService(KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate, OrderManageService orderManageService) {
        this.kafkaTemplate = kafkaTemplate;
        this.orderManageService = orderManageService;
    }
    
    @KafkaListener(id = "payment-dlq", topics = DLQ_TOPIC, groupId = "payment-dlq-retry")
    public void processDLQ(OrderDLQWrapper wrapper) {
        LOG.info("Processing DLQ message: Order ID {} - Retry count: {}", wrapper.getOriginalOrder().getId(), wrapper.getRetryCount(), wrapper.getErrorMessage());
        if (wrapper.getRetryCount() >= MAX_RETRIES) {
            LOG.error("Max retries exceeded for order {}, moving to permanent DLQ", wrapper.getOriginalOrder().getId());
            return;
        }
        try {
            // Wait before try (exponential backoff)
            int delay = (int) Math.pow(2, wrapper.getRetryCount()) * 1000;
            Thread.sleep(delay);

            // Retry processing
            Order order = wrapper.getOriginalOrder(); 
            if ("NEW".equals(order.getStatus())) {
                orderManageService.reserve(order);
            } else {
                orderManageService.confirm(order);
            }   
            LOG.info("Successfully reprocessed order {} from DLQ: {}", order.getId());
            return;
        } catch (Exception e) {
            LOG.error("Retry failed to process order {} in processDLQ(): {}", wrapper.getOriginalOrder().getId(), e.getMessage(), e);
            wrapper.setRetryCount(wrapper.getRetryCount() + 1);
            wrapper.setErrorMessage(e.getMessage());
            wrapper.setErrorClass(e.getClass().getName());
            wrapper.setTimestamp(System.currentTimeMillis());
            kafkaTemplate.send(DLQ_TOPIC, wrapper.getOriginalOrder().getId(), wrapper);
        }
    }
}
