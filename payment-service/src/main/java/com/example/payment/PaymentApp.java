package com.example.payment;

import com.example.payment.domain.Customer;
import com.example.payment.repository.CustomerRepository;
import com.example.payment.service.OrderManageService;
import com.stream.base.domain.Order;
import com.stream.base.domain.OrderDLQWrapper;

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
import net.datafaker.Faker;

@SpringBootApplication
@EnableKafka
public class PaymentApp {

    private static final Logger LOG = LoggerFactory.getLogger(PaymentApp.class);

    public static void main(String[] args) {
        SpringApplication.run(PaymentApp.class, args);
    }

    @Autowired
    private OrderManageService orderManageService;

    @Autowired
    private CustomerRepository customerRepository;

    @Autowired
    private KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate;

    // @KafkaListener(id = "orders", topics = "orders", groupId = "payment")
    // public void onEvent(Order o) {
    //     LOG.info("Received in onEvent(): {}", o);
    //     if (o.getStatus().equals("NEW")) {
    //         orderManageService.reserve(o);
    //     } else {
    //         orderManageService.confirm(o);
    //     }
    // }

    // Use DLQ wrapper to handle errors
    @KafkaListener(id = "orders", topics = "orders", groupId = "payment")
    public void onEvent(Order o) {
        LOG.info("Received in onEvent(): {}", o);
        try {
            if ("NEW".equals(o.getStatus())) {
                orderManageService.reserve(o);
            } else {
                orderManageService.confirm(o);
            }
        } catch (Exception e) {
            LOG.error("Failed to process order {} in onEvent(): {}", o.getId(), e.getMessage(), e);
            sendToDLQ(o, e);
            // Optionally, acknowledge the message to avoid reprocessing
        }
    }

    private void sendToDLQ(Order o, Exception e) {
        String dlqTopic = "orders.payment.DLQ";

        OrderDLQWrapper wrapper = new OrderDLQWrapper();
        wrapper.setOriginalOrder(o);
        wrapper.setErrorMessage(e.getMessage());
        wrapper.setErrorClass(e.getClass().getName());
        wrapper.setTimestamp(System.currentTimeMillis());
        wrapper.setRetryCount(0);
        wrapper.setService("payment");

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
        Faker faker = new Faker();
        // generate 20 customers with random amount available
        for (int i = 0; i < 20; i++) {
            int count = r.nextInt(1000);
            Customer customer = new Customer(null, faker.name().fullName(), count, 0);
            customerRepository.save(customer);
        }
    }

}
