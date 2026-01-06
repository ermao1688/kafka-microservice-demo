package com.example.payment;

import com.example.payment.domain.Customer;
import com.example.payment.repository.CustomerRepository;
import com.example.payment.service.OrderManageService;
import com.stream.base.domain.Order;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;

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

    @KafkaListener(id = "orders", topics = "orders", groupId = "payment")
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
        Faker faker = new Faker();
        // generate 20 customers with random amount available
        for (int i = 0; i < 20; i++) {
            int count = r.nextInt(1000);
            Customer customer = new Customer(null, faker.name().fullName(), count, 0);
            customerRepository.save(customer);
        }
    }

}
