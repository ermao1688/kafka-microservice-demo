# Co-Partitioning in Kafka Streams

## What is Co-Partitioning?

**Co-partitioning** is a requirement for Kafka Streams joins where all joined topics must have:
1. The **same number of partitions**
2. The **same key type**
3. The **same partitioning strategy**

This ensures that records with the same key end up in the same partition across all topics.

## Why is it Required?

Kafka Streams creates one task per partition. Each task processes **only its assigned partition** from all input topics.

### How Joins Work:

```
Task 0 processes:
  ├─ payment-orders partition 0
  ├─ stock-orders partition 0
  └─ Joins records with matching keys

Task 1 processes:
  ├─ payment-orders partition 1
  ├─ stock-orders partition 1
  └─ Joins records with matching keys

Task 2 processes:
  ├─ payment-orders partition 2
  ├─ stock-orders partition 2
  └─ Joins records with matching keys
```

If Order ID 5 is in:
- `payment-orders` partition 0
- `stock-orders` partition 1

They'll be processed by **different tasks** and **never meet**! ❌

## Current Configuration

All topics in this project use **3 partitions**:

```java
orders:         3 partitions
payment-orders: 3 partitions
stock-orders:   3 partitions
```

This is **REQUIRED** for the stream join in `OrderApp.java`:

```java
stream.join(builder.stream("stock-orders"), ...)
```

## What Happens if You Change Partition Count?

### Scenario: Change stock-orders to 5 partitions

```java
payment-orders: 3 partitions
stock-orders:   5 partitions  ← CHANGED!
```

**Result:**
```
❌ Application fails to start
❌ TopologyException: Topics not co-partitioned!
❌ Expected partition count: 3, actual: 5
```

**Error Message:**
```
org.apache.kafka.streams.errors.TopologyException: 
Invalid topology: Topics 'payment-orders' and 'stock-orders' 
are not co-partitioned. Expected number of partitions to be the same.
```

## Partition Distribution Example

With 3 partitions, Order IDs distribute as:

```
Order ID 1: hash(1) % 3 = partition 0 (all topics)
Order ID 2: hash(2) % 3 = partition 0 (all topics)
Order ID 3: hash(3) % 3 = partition 1 (all topics)
Order ID 4: hash(4) % 3 = partition 1 (all topics)
Order ID 5: hash(5) % 3 = partition 2 (all topics)
Order ID 6: hash(6) % 3 = partition 0 (all topics)
```

**Notice:** Same Order ID → Same partition across ALL topics!

## Visual Flow

```
┌──────────────────────────────────────────────────────┐
│           payment-orders (3 partitions)              │
├──────────────────────────────────────────────────────┤
│ Partition 0: Order 1, 2, 6                          │
│ Partition 1: Order 3, 4                             │
│ Partition 2: Order 5                                │
└────────────────────┬─────────────────────────────────┘
                     │
                     │ Co-partitioned ✓
                     ▼
┌──────────────────────────────────────────────────────┐
│            stock-orders (3 partitions)               │
├──────────────────────────────────────────────────────┤
│ Partition 0: Order 1, 2, 6   ◄── Same as payment!  │
│ Partition 1: Order 3, 4      ◄── Same as payment!  │
│ Partition 2: Order 5         ◄── Same as payment!  │
└────────────────────┬─────────────────────────────────┘
                     │
                     ▼
              ┌─────────────┐
              │   Join ✓    │
              │  Succeeds   │
              └─────────────┘
```

## How to Safely Change Partition Count

⚠️ **Warning:** Changing partition count is VERY disruptive!

If you absolutely must change:

### Step 1: Stop All Services
```bash
# Stop all microservices
# Stop Kafka Streams applications
```

### Step 2: Delete Existing Topics
```bash
podman exec -it redpanda rpk topic delete orders payment-orders stock-orders
```

### Step 3: Update Configuration
```java
@Bean
public NewTopic orderTopic() {
    return TopicBuilder.name("orders")
            .partitions(6)  // Changed from 3 to 6
            .compact()
            .build();
}

@Bean
public NewTopic paymentTopic() {
    return TopicBuilder.name("payment-orders")
            .partitions(6)  // Must match!
            .compact()
            .build();
}

@Bean
public NewTopic stockTopic() {
    return TopicBuilder.name("stock-orders")
            .partitions(6)  // Must match!
            .compact()
            .build();
}
```

### Step 4: Clear Kafka Streams State
```bash
rm -rf /tmp/kafka-streams/*
```

### Step 5: Restart Services
```bash
# Start order-service (creates topics)
# Start payment-service
# Start stock-service
```

### Step 6: Verify
```bash
podman exec -it redpanda rpk topic describe orders
podman exec -it redpanda rpk topic describe payment-orders
podman exec -it redpanda rpk topic describe stock-orders

# All should show same partition count
```

## Recommendations

### Use a Constant
Define partition count in one place:

```java
public class KafkaConfig {
    public static final int PARTITION_COUNT = 3;
}

@Bean
public NewTopic orderTopic() {
    return TopicBuilder.name("orders")
            .partitions(KafkaConfig.PARTITION_COUNT)
            .compact()
            .build();
}

@Bean
public NewTopic paymentTopic() {
    return TopicBuilder.name("payment-orders")
            .partitions(KafkaConfig.PARTITION_COUNT)
            .compact()
            .build();
}

@Bean
public NewTopic stockTopic() {
    return TopicBuilder.name("stock-orders")
            .partitions(KafkaConfig.PARTITION_COUNT)
            .compact()
            .build();
}
```

### Document Dependencies
Add comments explaining why partition count must match:

```java
/**
 * CRITICAL: All topics involved in stream joins MUST have the same
 * number of partitions. See CO-PARTITIONING-GUIDE.md for details.
 * 
 * Current partition count: 3
 * 
 * Topics that must be co-partitioned:
 * - orders
 * - payment-orders
 * - stock-orders
 */
```

### Monitor in Production
Add health checks to verify co-partitioning:

```java
@Component
public class CoPartitioningHealthCheck {
    
    @Autowired
    private Admin kafkaAdmin;
    
    public boolean areTopicsCoPartitioned() {
        Map<String, TopicDescription> topics = kafkaAdmin.describeTopics(
            List.of("orders", "payment-orders", "stock-orders")
        ).all().get();
        
        long partitionCount = topics.get("orders")
            .partitions()
            .size();
            
        return topics.values().stream()
            .allMatch(t -> t.partitions().size() == partitionCount);
    }
}
```

## Common Mistakes

### ❌ Mistake 1: Adding topics incrementally with different counts
```java
// Initially
orders: 3 partitions

// Later, someone adds
payment-orders: 5 partitions  // Different!
```

### ❌ Mistake 2: Changing partition count in production
```bash
# This will break existing data!
rpk topic alter-config orders --set cleanup.policy=compact
rpk topic add-partitions orders --num 5
```

### ❌ Mistake 3: Using different keys
```java
// payment-service
kafkaTemplate.send("payment-orders", order.getId(), order);

// stock-service  
kafkaTemplate.send("stock-orders", order.getProductId(), order);  // Wrong key!
```

## Summary

| Requirement | Your Config | Required? |
|------------|-------------|-----------|
| Same partition count | ✅ All have 3 | ✅ YES |
| Same key type | ✅ All use Long | ✅ YES |
| Same partitioner | ✅ All default | ✅ YES |

**Your current configuration is CORRECT!** 🎯

Do NOT change partition count unless you:
1. Understand the impact
2. Can afford downtime
3. Can lose existing data
4. Change ALL topics together

## Further Reading

- [Kafka Streams Documentation - Join Requirements](https://kafka.apache.org/documentation/streams/)
- [Co-partitioning in Kafka Streams](https://www.confluent.io/blog/guide-to-stream-processing-and-kafka-streams/)
- [Kafka Partitioning Strategies](https://www.confluent.io/blog/apache-kafka-producer-improvements-sticky-partitioner/)

