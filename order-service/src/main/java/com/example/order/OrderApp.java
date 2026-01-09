package com.example.order;

import com.example.order.service.OrderManageService;
import com.stream.base.domain.Order;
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
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.util.Map;

@SpringBootApplication
@EnableAsync
@EnableKafkaStreams
public class OrderApp {
	private static final Logger LOG = LoggerFactory.getLogger(OrderApp.class);

	@Autowired
	private OrderManageService orderManageService;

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

		// Join with error handling
		Map<String,KStream<Long,Order>> branches = paymentStream
			.leftJoin(stockStream, 
				(payment, stock) -> {
					try {
						if (stock == null) {
							LOG.warn("No matching stock order for payment order {}", payment.getId());
							return null; // Will be filtered to DLQ
						}
						return orderManageService.confirm(payment, stock);
					} catch (Exception e) {
						LOG.error("Error in join() for order {}: {}", payment.getId(), e.getMessage(), e);
						return null; // Will be filtered to DLQ
					}
				},
				JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(10)),
				StreamJoined.with(Serdes.Long(), orderJsonSerde, orderJsonSerde))
		.split()
		.branch((k, v) -> v != null, Branched.as("success"))
		.branch((k, v) -> v == null, Branched.as("dlq"))
		.noDefaultBranch();
		
		// Successful orders
		KStream<Long, Order> successStream = branches.get("success");
		if (successStream != null) {
			successStream.peek((k, o) -> LOG.info("Successfully processed order {}", o)).to("orders");
		}

		// Failed orders to DLQ
		KStream<Long, Order> dlqStream = branches.get("dlq");
		if (dlqStream != null) {
			dlqStream.peek((k, o) -> LOG.warn("Sent to DLQ: key={}", k)).to("orders.join.DLQ");
		}

		return successStream;
	}
}
