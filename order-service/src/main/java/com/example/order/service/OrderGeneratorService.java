package com.example.order.service;

import com.stream.base.domain.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.util.Random;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class OrderGeneratorService {

    private static Random RAND = new Random();
    private AtomicLong id = new AtomicLong();
    private Executor executor;
    private KafkaTemplate<Long, Order> kafkaTemplate;

    public OrderGeneratorService(Executor executor, KafkaTemplate<Long, Order> kafkaTemplate) {
        this.executor = executor;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Async
    public void generate() {
        for (int i = 0; i < 100; i++) {
            int x = RAND.nextInt(5) + 1;
            Order o = new Order(id.incrementAndGet(),
                    RAND.nextLong(20) + 1,    // customerId: 1-20 (matches PaymentApp)
                    RAND.nextLong(100) + 1,   // productId: 1-100 (subset of 1000 products)
                    "NEW");
            o.setPrice(100 * x);
            o.setProductCount(x);
            kafkaTemplate.send("orders", o.getId(), o);
        }
    }
}
