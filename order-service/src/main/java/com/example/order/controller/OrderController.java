package com.example.order.controller;

import com.example.order.service.OrderGeneratorService;
import com.stream.base.domain.Order;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private static final Logger LOG = LoggerFactory.getLogger(OrderController.class);
    private static final String PAYMENT_SERVICE_URL = "http://localhost:8091";
    private static final String STOCK_SERVICE_URL = "http://localhost:8092";
    
    private AtomicLong id = new AtomicLong();
    private KafkaTemplate<Long, Order> kafkaTemplate;
    private StreamsBuilderFactoryBean streamsBuilderFactoryBean;
    private OrderGeneratorService orderGeneratorService;
    private RestTemplate restTemplate;

    public OrderController(KafkaTemplate<Long, Order> kafkaTemplate,
                           StreamsBuilderFactoryBean streamsBuilderFactoryBean,
                           OrderGeneratorService orderGeneratorService,
                           RestTemplate restTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.streamsBuilderFactoryBean = streamsBuilderFactoryBean;
        this.orderGeneratorService = orderGeneratorService;
        this.restTemplate = restTemplate;
    }

    @PostMapping
    public Order create(@RequestBody Order order) {
        order.setId(id.incrementAndGet());
        kafkaTemplate.send("orders", order.getId(), order)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    LOG.info("Sent Order ID {} to partition {} at offset {}", 
                        order.getId(), 
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                } else {
                    LOG.error("Failed to send order: {}", ex.getMessage());
                }
            });
        LOG.info("Sent in create(): {}", order);
        return order;
    }

    @GetMapping
    public List<Order> all() {
        List<Order> orders = new ArrayList<>();
        ReadOnlyKeyValueStore<Long, Order> store = streamsBuilderFactoryBean
                .getKafkaStreams()
                .store(StoreQueryParameters.fromNameAndType("orders",
                        QueryableStoreTypes.keyValueStore()));
        KeyValueIterator<Long, Order> it = store.all();
        it.forEachRemaining(kv -> orders.add(kv.value));
        return orders;
    }

    @PostMapping("/generate")
    public boolean generate() {
        orderGeneratorService.generate();
        return true;
    }

    @GetMapping("/customers")
    public List<?> getAllCustomers() {
        LOG.info("Fetching all customers from payment service");
        ResponseEntity<List<?>> response = restTemplate.exchange(
                PAYMENT_SERVICE_URL + "/customers",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<List<?>>() {}
        );
        return response.getBody();
    }

    @GetMapping("/products")
    public List<?> getAllProducts() {
        LOG.info("Fetching all products from stock service");
        ResponseEntity<List<?>> response = restTemplate.exchange(
                STOCK_SERVICE_URL + "/products",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<List<?>>() {}
        );
        return response.getBody();
    }

    @GetMapping("/customers/{id}")
    public Object getCustomerById(@PathVariable Long id) {
        LOG.info("Fetching customer with id: {} from payment service", id);
        try {
            Object customer = restTemplate.getForObject(
                    PAYMENT_SERVICE_URL + "/customers/" + id,
                    Object.class
            );
            return customer;
        } catch (Exception e) {
            LOG.error("Error fetching customer with id: {}", id, e);
            return null;
        }
    }

    @GetMapping("/products/{id}")
    public Object getProductById(@PathVariable Long id) {
        LOG.info("Fetching product with id: {} from stock service", id);
        try {
            Object product = restTemplate.getForObject(
                    STOCK_SERVICE_URL + "/products/" + id,
                    Object.class
            );
            return product;
        } catch (Exception e) {
            LOG.error("Error fetching product with id: {}", id, e);
            return null;
        }
    }
}
