package com.stream.stock;

import com.stream.base.domain.Order;
import com.stream.stock.domain.Product;
import com.stream.stock.repository.ProductRepository;
import com.stream.stock.service.OrderManageService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;

import java.util.Random;

@SpringBootApplication
public class StockApp {
    private static final Logger LOG = LoggerFactory.getLogger(StockApp.class);
    public static void main(String[] args) {

        SpringApplication.run(StockApp.class, args);
    }

    @Autowired
    private OrderManageService orderManageService;

    @Autowired
    private ProductRepository productRepository;

    @KafkaListener(id = "orders", topics = "orders", groupId = "stock")
    public void onEvent(Order o) {
        LOG.info("Received in onEvent(): {}", o);
        if (o.getStatus().equals("NEW")) {
            orderManageService.reserve(o);
        } else {
            orderManageService.confirm(o);
        }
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
