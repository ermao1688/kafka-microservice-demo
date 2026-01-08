package com.example.payment.service;

import com.example.payment.domain.Customer;
import com.example.payment.repository.CustomerRepository;
import com.stream.base.domain.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderManageService {
    private static final String SOURCE = "payment";
    private static final Logger LOG = LoggerFactory.getLogger(OrderManageService.class);
    private CustomerRepository customerRepository;
    private KafkaTemplate<Long, Order> kafkaTemplate;

    public OrderManageService(CustomerRepository customerRepository, KafkaTemplate<Long, Order> kafkaTemplate) {
        this.customerRepository = customerRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    public void reserve(Order order) {
        Customer customer = customerRepository.findById(order.getCustomerId()).orElseThrow();
        LOG.info("Found in reserve()_1: {}", customer);
        if (order.getPrice() < customer.getAmountAvailable()) {
            order.setStatus("ACCEPT");
            customer.setAmountReserved(customer.getAmountReserved() + order.getPrice());
            customer.setAmountAvailable(customer.getAmountAvailable() - order.getPrice());
        } else {
            order.setStatus("REJECT");
        }
        order.setSource(SOURCE);
        customerRepository.save(customer);
        kafkaTemplate.send("payment-orders", order.getId(), order)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    LOG.info("Sent to payment-orders: Order ID {} → partition {} at offset {}", 
                        order.getId(), 
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                }
            });
        LOG.info("Sent in reserve(): {}", order);
        LOG.info("Found in reserve()_2: {}", customer);
    }

    public void confirm(Order order) {
        Customer customer = customerRepository.findById(order.getCustomerId()).orElseThrow();
        LOG.info("Found in confirm()_1: {}", customer);
        if (order.getStatus().equals("CONFIRMED")) {
            customer.setAmountReserved(customer.getAmountReserved() - order.getPrice());
            customerRepository.save(customer);
        } else if (order.getStatus().equals("ROLLBACK") && !order.getSource().equals(SOURCE)) {
            customer.setAmountReserved(customer.getAmountReserved() - order.getPrice());
            customer.setAmountAvailable(customer.getAmountAvailable() + order.getPrice());
            customerRepository.save(customer);
        }
        LOG.info("Found in confirm()_2: {}", customer);
    }
}
