# Dead Letter Queue (DLQ) Testing Guide

This guide provides comprehensive instructions for testing the DLQ functionality in the Kafka microservices demo.

## Overview

The system implements DLQ at multiple levels:
1. **Payment Service**: Consumer-level DLQ for order processing failures
2. **Stock Service**: Consumer-level DLQ for order processing failures (if implemented)
3. **Order Service**: Stream-level DLQ for join failures

## Prerequisites

1. Kafka/Redpanda running: `./start-kafka.sh`
2. All services compiled: `mvn clean package`
3. DLQ topics created: `./create-dlq-topics.sh`

## Setup

### Step 1: Start Kafka
```bash
./start-kafka.sh
```

### Step 2: Create DLQ Topics
```bash
chmod +x create-dlq-topics.sh
./create-dlq-topics.sh
```

### Step 3: Start Services
```bash
# Terminal 1: Order Service
cd order-service
mvn spring-boot:run

# Terminal 2: Payment Service
cd payment-service
mvn spring-boot:run

# Terminal 3: Stock Service
cd stock-service
mvn spring-boot:run
```

## Testing Scenarios

### Scenario 1: Valid Order (Baseline)
**Purpose**: Verify normal flow works before testing failures.

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 1,
    "productCount": 5,
    "price": 100,
    "status": "NEW"
  }'
```

**Expected Result**: Order succeeds, no DLQ messages.

---

### Scenario 2: Invalid Customer (Payment Failure)
**Purpose**: Test payment service DLQ when customer doesn't exist.

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 999999,
    "productId": 1,
    "productCount": 5,
    "price": 100,
    "status": "NEW"
  }'
```

**Expected Result**:
- Payment service logs error: `NoSuchElementException` or similar
- Message sent to `orders.payment.DLQ`
- Check with: `./monitor-dlq.sh` (option 1)

**Verification**:
```bash
# Check payment service logs
grep "Failed to process order" payment-service.log

# Monitor DLQ
./monitor-dlq.sh  # Select option 1
```

---

### Scenario 3: Invalid Product (Stock Failure)
**Purpose**: Test stock service DLQ when product doesn't exist.

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 999999,
    "productCount": 5,
    "price": 100,
    "status": "NEW"
  }'
```

**Expected Result**:
- Stock service logs error: `NoSuchElementException`
- Message sent to `orders.stock.DLQ` (if stock DLQ is implemented)

---

### Scenario 4: Join Timeout (Orphaned Order)
**Purpose**: Test Kafka Streams DLQ when one side of join is missing.

**Important**: First ensure DLQ topics are created:
```bash
./create-dlq-topics.sh
```

**Method 1**: Create orphaned payment order (no matching stock order)

⚠️ **Note**: Due to key serialization requirements (Long vs String), this test is challenging with rpk. 
The recommended approach is to trigger a real order that only succeeds in one service.

**Simplified Test** - Create order with invalid product (payment succeeds, stock fails):
```bash
# This will create an order where payment succeeds but stock rejects
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 999999,
    "productCount": 1000000,
    "price": 50,
    "status": "NEW"
  }'
```

**What happens**:
- Payment service: ACCEPT (customer has funds)
- Stock service: Product doesn't exist or insufficient stock → REJECT or no response
- Order service: One side missing/rejected → may timeout → DLQ

**Expected Result**:
- After 10-15 seconds (join window expires)
- Order service logs: "No matching stock order" or null value detected
- Message sent to `orders.join.DLQ`

**Verification**:
```bash
# Wait 15 seconds, then check
./monitor-dlq.sh  # Select option 3

# Check order service logs
# Look for "Sent to DLQ" messages
```

**Alternative**: If you need to produce directly to Kafka, stop the services and clean state first:
```bash
# 1. Stop all services
# 2. Clean stream state: rm -rf /tmp/kafka-streams/*
# 3. Reset consumer group: podman exec redpanda rpk group delete orders --brokers localhost:61429
# 4. Restart services
```

---

### Scenario 5: Insufficient Customer Balance
**Purpose**: Test business logic rejection.

```bash
# First, check customer balances
curl http://localhost:8091/customers

# Create expensive order that exceeds balance
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 1,
    "productCount": 5,
    "price": 99999,
    "status": "NEW"
  }'
```

**Expected Result**:
- Order status: "REJECT" (not a DLQ case, handled gracefully)
- No DLQ message (business rejection, not technical failure)

---

### Scenario 6: Stress Test
**Purpose**: Test DLQ under load with mixed valid/invalid orders.

```bash
chmod +x test-dlq-scenarios.sh
./test-dlq-scenarios.sh  # Select option 6
```

**Expected Result**:
- Multiple orders processed
- Some succeed, some go to DLQ
- System remains stable

---

## Monitoring Tools

### 1. Check DLQ Statistics
```bash
chmod +x check-dlq-stats.sh
./check-dlq-stats.sh
```

Shows message counts for all DLQ topics.

### 2. Monitor DLQ in Real-Time
```bash
chmod +x monitor-dlq.sh
./monitor-dlq.sh
```

Interactive tool to consume from specific DLQ topics.

### 3. Service Logs
```bash
# Payment service
tail -f logs/payment-service.log | grep -E "DLQ|Failed|Error"

# Order service
tail -f logs/order-service.log | grep -E "DLQ|Failed|Error"

# Stock service
tail -f logs/stock-service.log | grep -E "DLQ|Failed|Error"
```

---

## Understanding DLQ Messages

### Payment Service DLQ Message Structure
```json
{
  "originalOrder": {
    "id": 123,
    "customerId": 999999,
    "productId": 1,
    "productCount": 5,
    "price": 100,
    "status": "NEW"
  },
  "errorMessage": "No value present",
  "errorClass": "java.util.NoSuchElementException",
  "timestamp": 1704729600000,
  "retryCount": 0,
  "service": "payment"
}
```

### Order Service DLQ Message
Orders that fail to join within the time window (null values).

---

## Retry Mechanism Testing

If `DLQRetryService` is enabled in payment-service:

### Test Automatic Retry
1. Trigger a failure that might be transient
2. Check DLQ: `./monitor-dlq.sh`
3. Watch for automatic retry attempts in logs
4. After max retries (3), message stays in DLQ

### Manual Replay
```bash
# Consume message from DLQ
MESSAGE=$(podman exec redpanda rpk topic consume orders.payment.DLQ \
  --brokers localhost:61429 --num 1 -f '%v')

# Replay to original topic
echo "$MESSAGE" | podman exec -i redpanda rpk topic produce orders \
  --brokers localhost:61429 \
  --key "123"
```

---

## Troubleshooting

### DLQ Topics Not Created
```bash
./create-dlq-topics.sh
```

### No Messages in DLQ Despite Failures
1. Check if exception is caught: Review `PaymentApp.onEvent()` try-catch
2. Verify KafkaTemplate is injected: Check `@Autowired` annotation
3. Check logs for "Failed to send to DLQ"

### Messages Not Being Consumed from DLQ
1. Verify consumer group: Check `DLQRetryService` configuration
2. Check consumer logs: `grep "DLQRetryService" payment-service.log`
3. Verify topic exists: `podman exec redpanda rpk topic list`

### Join Window Too Short
If legitimate orders go to `orders.join.DLQ`:
1. Increase join window in `OrderApp.java`: `JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(30))`
2. Rebuild and restart order-service

---

## Cleanup

### Clear DLQ Messages
```bash
# Delete and recreate DLQ topics
podman exec redpanda rpk topic delete orders.payment.DLQ --brokers localhost:61429
podman exec redpanda rpk topic delete orders.stock.DLQ --brokers localhost:61429
podman exec redpanda rpk topic delete orders.join.DLQ --brokers localhost:61429

# Recreate
./create-dlq-topics.sh
```

### Reset Consumer Groups
```bash
# Reset payment DLQ consumer
podman exec redpanda rpk group delete payment-dlq-retry --brokers localhost:61429
```

---

## Advanced: Prometheus Metrics (Future Enhancement)

Add to `application.yml`:
```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,prometheus,metrics
  metrics:
    export:
      prometheus:
        enabled: true
```

Query DLQ metrics:
- `kafka_consumer_records_consumed_total{topic="orders.payment.DLQ"}`
- `kafka_producer_records_sent_total{topic="orders.payment.DLQ"}`

---

## Summary Checklist

- [ ] DLQ topics created
- [ ] Services started
- [ ] Tested valid order (baseline)
- [ ] Tested invalid customer (payment DLQ)
- [ ] Tested invalid product (stock DLQ)
- [ ] Tested join timeout (order DLQ)
- [ ] Monitored DLQ messages
- [ ] Verified retry logic (if enabled)
- [ ] Stress tested system
- [ ] Reviewed service logs

---

## Next Steps

1. **Add Alerting**: Integrate with monitoring systems (Grafana, Prometheus)
2. **DLQ Dashboard**: Create UI to view and replay DLQ messages
3. **Persistent DLQ**: Store permanent failures in database
4. **Circuit Breaker**: Add resilience patterns for repeated failures

