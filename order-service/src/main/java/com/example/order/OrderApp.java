package com.example.order;

import com.example.order.service.OrderManageService;
import com.stream.base.domain.Order;
import com.stream.base.domain.OrderDLQWrapper;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;

@SpringBootApplication
@EnableAsync
@EnableKafkaStreams
public class OrderApp {
	private static final Logger LOG = LoggerFactory.getLogger(OrderApp.class);

	@Autowired
	private OrderManageService orderManageService;

	@Autowired
	private KafkaTemplate<Long, OrderDLQWrapper> kafkaTemplate;

	public static void main(String[] args) {
		SpringApplication.run(OrderApp.class, args);
	}

	@Bean
	public NewTopic orderTopic() {
		return TopicBuilder.name("orders")
				.partitions(3)
				.compact()
				.build();
	}

	// IMPORTANT: All these topics MUST have the same number of partitions
	// because they are joined in Kafka Streams. Changing partition count
	// will break the stream join!
	@Bean
	public NewTopic paymentTopic() {
		return TopicBuilder.name("payment-orders")
				.partitions(3) // Must match stock-orders and orders
				.compact()
				.build();
	}

	@Bean
	public NewTopic stockTopic() {
		return TopicBuilder.name("stock-orders")
				.partitions(3)
				.compact()
				.build();
	}

	// Original stream method - commented out to avoid duplicate topology
	// Now using dlqStream() below which includes DLQ handling
	// @Bean
	// public KStream<Long, Order> stream(StreamsBuilder builder) {
	// 	JsonSerde<Order> orderJsonSerde = new JsonSerde<>(Order.class);
	// 	KStream<Long, Order> stream = builder.stream("payment-orders", Consumed.with(Serdes.Long(), orderJsonSerde));
	// 	stream.join(builder.stream("stock-orders"),
	// 			orderManageService::confirm,
	// 			JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(10)),
	// 			StreamJoined.with(Serdes.Long(), orderJsonSerde, orderJsonSerde))
	// 			.peek((k, o) -> LOG.info("Output in stream(): {}", o))
	// 			.to("orders");
	// 	return stream;
	// }

	@Bean
	public KTable<Long, Order> table(StreamsBuilder builder) {
		KeyValueBytesStoreSupplier store = Stores.persistentKeyValueStore("orders");
		JsonSerde<Order> orderJsonSerde = new JsonSerde<>(Order.class);
		KStream<Long, Order> stream = builder.stream("orders", Consumed.with(Serdes.Long(), orderJsonSerde));
		return stream.toTable(Materialized.<Long, Order>as(store)
				.withKeySerde(Serdes.Long())
				.withValueSerde(orderJsonSerde));
	}

	@Bean
	public RestTemplate restTemplate() {
		return new RestTemplate();
	}

	// Stream with DLQ processing using branching
	@Bean
	public KStream<Long, Order> stream(StreamsBuilder builder) {
		JsonSerde<Order> orderJsonSerde = new JsonSerde<>(Order.class);

		KStream<Long, Order> paymentStream = builder.stream("payment-orders", Consumed.with(Serdes.Long(), orderJsonSerde));
		KStream<Long, Order> stockStream = builder.stream("stock-orders", Consumed.with(Serdes.Long(), orderJsonSerde));

		// Join with error handling - using outerJoin to catch orphaned messages
		// We'll mark orphaned orders with a special status "__DLQ__" so we can filter them later
		KStream<Long, Order> joinedStream = paymentStream
			.outerJoin(stockStream, 
				(payment, stock) -> {
					try {
						// Case 1: Both payment and stock exist
						if (payment != null && stock != null) {
							return orderManageService.confirm(payment, stock);
						}
						// Case 2: Only payment exists (stock failed/missing) - mark for DLQ
						if (payment != null && stock == null) {
							LOG.warn("No matching stock order for payment order {} - routing to DLQ", payment.getId());
							// Mark this order for DLQ by setting a special status
							payment.setStatus("__DLQ__");
							payment.setSource("payment-only"); // Track which side failed
							return payment;
						}
						// Case 3: Only stock exists (payment failed/missing) - mark for DLQ
						if (payment == null && stock != null) {
							LOG.warn("No matching payment order for stock order {} - routing to DLQ", stock.getId());
							stock.setStatus("__DLQ__");
							stock.setSource("stock-only");
							return stock;
						}
						// Case 4: Both null (shouldn't happen)
						return null;
					} catch (Exception e) {
						LOG.error("Error in join() for order: {}", e.getMessage(), e);
						if (payment != null) {
							payment.setStatus("__DLQ__");
							payment.setSource("error");
							return payment;
						}
						return null;
					}
				},
				JoinWindows.ofTimeDifferenceAndGrace(Duration.ofSeconds(10), Duration.ofSeconds(5)),
				StreamJoined.with(Serdes.Long(), orderJsonSerde, orderJsonSerde));

		// Process DLQ orders separately before filtering  
		joinedStream.foreach((k, v) -> {
			if (v != null && "__DLQ__".equals(v.getStatus())) {
				LOG.warn("Detected DLQ order: key={}, id={}, source={}", k, v.getId(), v.getSource());
				
				// Create DLQ wrapper
				OrderDLQWrapper wrapper = new OrderDLQWrapper();
				wrapper.setOriginalOrder(v);
				wrapper.setErrorMessage("No matching " + 
					(v.getSource().equals("payment-only") ? "stock" : "payment") + 
					" order found within join window");
				wrapper.setErrorClass("JoinTimeoutException");
				wrapper.setTimestamp(System.currentTimeMillis());
				wrapper.setRetryCount(0);
				wrapper.setService("order-service");
				wrapper.setOriginalTopic(v.getSource().equals("payment-only") ? "payment-orders" : "stock-orders");
				
				// Send to DLQ using kafkaTemplate
				LOG.warn("Sending to DLQ: Order ID {}, Error: {}", 
					wrapper.getOriginalOrder().getId(), wrapper.getErrorMessage());
				kafkaTemplate.send("orders.join.DLQ", k, wrapper)
					.whenComplete((result, ex) -> {
						if (ex != null) {
							LOG.error("Failed to send to DLQ for order {}: {}", v.getId(), ex.getMessage());
						} else {
							LOG.info("Successfully sent to DLQ for order {}", v.getId());
						}
					});
			}
		});

		// Filter out DLQ orders and send successful ones to output topic
		KStream<Long, Order> successStream = joinedStream
			.filter((k, v) -> v != null && !"__DLQ__".equals(v.getStatus()))
			.peek((k, o) -> LOG.info("Successfully processed order {}", o));
		
		successStream.to("orders");

		return successStream;
	}
}
