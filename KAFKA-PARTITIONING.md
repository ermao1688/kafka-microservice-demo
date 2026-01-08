# Kafka Partitioning Explained

## How Messages Are Assigned to Partitions

### **Key-Based Partitioning (Used in This Project)**

```java
kafkaTemplate.send("orders", order.getId(), order);
                   ↑topic    ↑key        ↑value
```

**Formula:**
```
partition = hash(key) % number_of_partitions
```

**In your project:**
```
partition = hash(order.getId()) % 3
```

### **Example Message Distribution:**

```
Order ID 1 → hash(1) % 3 = Partition 1
Order ID 2 → hash(2) % 3 = Partition 2  
Order ID 3 → hash(3) % 3 = Partition 0
Order ID 4 → hash(4) % 3 = Partition 1
Order ID 5 → hash(5) % 3 = Partition 2
Order ID 6 → hash(6) % 3 = Partition 0
```

## Visual Flow

```
┌─────────────────────────────────────────────────────────┐
│              OrderController.create()                    │
│  kafkaTemplate.send("orders", orderId, order)           │
└────────────────────┬────────────────────────────────────┘
                     │
                     ▼
        ┌────────────────────────┐
        │   Kafka Partitioner    │
        │  hash(orderId) % 3     │
        └────────┬───────────────┘
                 │
     ┌───────────┼───────────┐
     │           │           │
     ▼           ▼           ▼
┌─────────┐ ┌─────────┐ ┌─────────┐
│Partition│ │Partition│ │Partition│
│    0    │ │    1    │ │    2    │
└─────────┘ └─────────┘ └─────────┘
     │           │           │
     └───────────┼───────────┘
                 │
                 ▼
        ┌────────────────────┐
        │   Consumer Group   │
        │     "payment"      │
        └────────────────────┘
                 │
     ┌───────────┼───────────┐
     ▼           ▼           ▼
┌──────────┐ ┌──────────┐ ┌──────────┐
│Consumer-1│ │Consumer-2│ │Consumer-3│
│processes │ │processes │ │processes │
│partition0│ │partition1│ │partition2│
└──────────┘ └──────────┘ └──────────┘
```

## Key Facts

### ✅ ONE Message → ONE Partition
- Each message is sent to **exactly one** partition
- Never duplicated across partitions within the same topic

### ✅ Same Key → Same Partition
- All messages with the same key go to the same partition
- Guarantees **ordering** for messages with the same key
- Example: All events for Order ID 5 → same partition

### ✅ Consumer Group Behavior
- Each partition is consumed by **exactly one consumer** in a group
- Multiple consumer groups can consume the same partition
- Example:
  - `payment` group: consumer-1 reads partition 0
  - `stock` group: consumer-A also reads partition 0
  - They work independently!

## What You'll See in Logs (After Restart)

### **Order Service:**
```
Sent Order ID 1 to partition 1 at offset 0
Sent Order ID 2 to partition 2 at offset 0
Sent Order ID 3 to partition 0 at offset 0
Sent Order ID 4 to partition 1 at offset 1
```

### **Payment Service:**
```
Received in onEvent(): Order(id=1, ...) from partition 1
Sent to payment-orders: Order ID 1 → partition 1 at offset 0
```

### **Stock Service:**
```
Received in onEvent(): Order(id=1, ...) from partition 1
Sent to stock-orders: Order ID 1 → partition 1 at offset 0
```

## Testing Partition Distribution

### **1. Send Orders with Sequential IDs**
```bash
# Order 1 → likely partition 1
curl -X POST http://localhost:8080/orders -H "Content-Type: application/json" \
  -d '{"customerId": 1, "productId": 1, "productCount": 1, "price": 100, "status": "NEW"}'

# Order 2 → likely partition 2
curl -X POST http://localhost:8080/orders -H "Content-Type: application/json" \
  -d '{"customerId": 2, "productId": 2, "productCount": 1, "price": 100, "status": "NEW"}'

# Order 3 → likely partition 0
curl -X POST http://localhost:8080/orders -H "Content-Type: application/json" \
  -d '{"customerId": 3, "productId": 3, "productCount": 1, "price": 100, "status": "NEW"}'
```

Watch the logs - you'll see each order going to a different partition!

### **2. Use rpk to Inspect Topics**
```bash
# List topics
podman exec -it redpanda rpk topic list

# Describe topic (shows partition count)
podman exec -it redpanda rpk topic describe orders

# Consume from specific partition
podman exec -it redpanda rpk topic consume orders --partition 0
podman exec -it redpanda rpk topic consume orders --partition 1
podman exec -it redpanda rpk topic consume orders --partition 2
```

## Partition Strategies

### **Current: Key-Based (Used Here)**
```java
kafkaTemplate.send(topic, key, value)
```
- Consistent hashing based on key
- Same key always goes to same partition
- Good for: Ordering guarantees per entity

### **Alternative: Round-Robin**
```java
kafkaTemplate.send(topic, value)  // no key!
```
- Messages distributed evenly
- No ordering guarantee
- Good for: Maximum throughput

### **Alternative: Custom Partitioner**
```java
public class CustomPartitioner implements Partitioner {
    public int partition(String topic, Object key, byte[] keyBytes,
                        Object value, byte[] valueBytes,
                        Cluster cluster) {
        // Your custom logic
        return customPartitionNumber;
    }
}
```

## Why 3 Partitions?

In `OrderApp.java`:
```java
@Bean
public NewTopic orderTopic() {
    return TopicBuilder.name("orders")
            .partitions(3)  // <-- Controls parallelism
            .compact()
            .build();
}
```

**Benefits:**
- ✅ Allows up to 3 parallel consumers
- ✅ Better throughput than single partition
- ✅ Not too many (overhead)

**Trade-offs:**
- More partitions = Higher throughput BUT higher overhead
- Fewer partitions = Lower overhead BUT lower max parallelism
- Common range: 3-30 partitions for most use cases

## Ordering Guarantees

### ✅ Within Partition
Messages with the **same key** are processed in order:
```
Order ID 1, Event A → Partition 1, Offset 0
Order ID 1, Event B → Partition 1, Offset 1
Order ID 1, Event C → Partition 1, Offset 2

Consumer sees: A → B → C (in order!)
```

### ❌ Across Partitions
No ordering guarantee between different partitions:
```
Order ID 1 → Partition 1, Offset 0
Order ID 2 → Partition 2, Offset 0
Order ID 3 → Partition 0, Offset 0

Consumer might see: 3 → 1 → 2 (any order!)
```

## Next Steps

After restarting your services, try:
1. Create several orders
2. Watch the partition assignments in logs
3. Run multiple payment-service instances
4. Observe partition rebalancing

Happy Kafka partitioning! 🎯

