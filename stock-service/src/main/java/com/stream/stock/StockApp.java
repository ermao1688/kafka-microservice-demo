package com.stream.stock;

import com.stream.base.domain.Order;
import com.stream.base.domain.OrderDLQWrapper;
import com.stream.stock.domain.Product;
import com.stream.stock.repository.ProductRepository;
import com.stream.stock.service.OrderManageService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Random;

@SpringBootApplication
@EnableKafka
public class StockApp {
    private static final Logger LOG = LoggerFactory.getLogger(StockApp.class);
    public static void main(String[] args) {

        SpringApplication.run(StockApp.class, args);
    }

    @Autowired
    private OrderManageService orderManageService;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate;

    @KafkaListener(id = "orders", topics = "orders", groupId = "stock")
    public void onEvent(Order o) {
        LOG.info("Received in onEvent(): {}", o);
        try {
            if ("NEW".equals(o.getStatus())) {
                orderManageService.reserve(o);
            } else {
                orderManageService.confirm(o);
            }
        } catch (Exception e) {
            LOG.error("Failed to process order {} in stock service: {}", o.getId(), e.getMessage(), e);
            sendToDLQ(o, e);
            // Optionally, acknowledge the message to avoid reprocessing
        }
    }

    private void sendToDLQ(Order o, Exception e) {
        String dlqTopic = "orders.stock.DLQ";

        OrderDLQWrapper wrapper = new OrderDLQWrapper();
        wrapper.setOriginalOrder(o);
        wrapper.setErrorMessage(e.getMessage());
        wrapper.setErrorClass(e.getClass().getName());
        wrapper.setTimestamp(System.currentTimeMillis());
        wrapper.setRetryCount(0);
        wrapper.setService("stock");

        kafkaTemplate.send(dlqTopic, o.getId(), wrapper)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    LOG.error("Failed to send to DLQ for order {}: {}", o.getId(), ex.getMessage(), ex);
                    // Consider persisting to database as fallback
                } else {
                    LOG.info("Sent to DLQ for order {}: {}", o.getId(), result.getRecordMetadata().toString());
                }
            });
    }

    @PostConstruct
    public void generateData() {
        Random r = new Random();
        // generate 100 products with random available items
        for (int i = 0; i < 100; i++) {
            int count = r.nextInt(1000);
            Product product = new Product(null, "Product" + i, count, 0);
            productRepository.save(product);
        }
    }
}
