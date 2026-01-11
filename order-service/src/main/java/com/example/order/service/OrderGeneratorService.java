package com.example.order.service;

import com.stream.base.domain.Order;
import com.stream.base.domain.Price;
import com.stream.base.domain.PriceSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.math.BigDecimal;
import java.util.Random;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class OrderGeneratorService {

    private static final Logger LOG = LoggerFactory.getLogger(OrderGeneratorService.class);
    private static Random RAND = new Random();
    private static final String PRICE_SERVICE_URL = "http://localhost:8093/prices/";
    
    private AtomicLong id = new AtomicLong();
    private Executor executor;
    private KafkaTemplate<Long, Order> kafkaTemplate;
    
    @Autowired
    private RestTemplate restTemplate;

    public OrderGeneratorService(Executor executor, KafkaTemplate<Long, Order> kafkaTemplate) {
        this.executor = executor;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Async
    public void generate() {
        for (int i = 0; i < 100; i++) {
            int x = RAND.nextInt(5) + 1;
            Long productId = RAND.nextLong(10) + 1;  // Use products 1-10 (matches initialized prices)
            Long customerId = RAND.nextLong(20) + 1; // customerId: 1-20 (matches PaymentApp)
            
            try {
                // Fetch current price from Price Service
                Price currentPrice = restTemplate.getForObject(PRICE_SERVICE_URL + productId, Price.class);
                
                if (currentPrice == null) {
                    LOG.warn("Price not found for product: {}, using fallback", productId);
                    // Fallback to old behavior
                    Order o = new Order(id.incrementAndGet(), customerId, productId, "NEW");
                    o.setPrice(100 * x);
                    o.setProductCount(x);
                    kafkaTemplate.send("orders", o.getId(), o);
                    continue;
                }
                
                // Create price snapshot
                PriceSnapshot priceSnapshot = new PriceSnapshot(
                    currentPrice.getPriceVersion(),
                    currentPrice.getEffectivePrice(),
                    currentPrice.getPriceType(),
                    System.currentTimeMillis()
                );
                
                // Create order with price snapshot
                Order o = new Order(id.incrementAndGet(), customerId, productId, x, priceSnapshot);
                o.setStatus("NEW");
                
                // Also set deprecated price field for backward compatibility
                o.setPrice(currentPrice.getEffectivePrice().intValue());
                
                kafkaTemplate.send("orders", o.getId(), o);
                LOG.debug("Generated order {} with price snapshot: version={}, price={}", 
                         o.getId(), priceSnapshot.getPriceVersion(), priceSnapshot.getEffectivePrice());
                         
            } catch (Exception e) {
                LOG.error("Failed to fetch price for product {}: {}, using fallback", productId, e.getMessage());
                // Fallback to old behavior
                Order o = new Order(id.incrementAndGet(), customerId, productId, "NEW");
                o.setPrice(100 * x);
                o.setProductCount(x);
                kafkaTemplate.send("orders", o.getId(), o);
            }
        }
    }
}
