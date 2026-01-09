# Dead Letter Queue (DLQ) Implementation Overview

## 🎯 Quick Start

```bash
# 1. Start Kafka and create DLQ topics
./start-kafka.sh
./create-dlq-topics.sh

# 2. Start all services (in separate terminals)
cd order-service && mvn spring-boot:run
cd payment-service && mvn spring-boot:run  
cd stock-service && mvn spring-boot:run

# 3. Run quick test
./quick-test-dlq.sh

# 4. Monitor DLQ messages
./monitor-dlq.sh
```

---

## 📋 Architecture Overview

```
                    ┌─────────────────┐
                    │  Order Service  │
                    │   (Kafka API)   │
                    └────────┬────────┘
                             │
                  ┌──────────┴──────────┐
                  ▼                     ▼
         ┌────────────────┐    ┌────────────────┐
         │ Payment Orders │    │  Stock Orders  │
         │     Topic      │    │     Topic      │
         └────────┬───────┘    └────────┬───────┘
                  │                     │
                  ▼                     ▼
         ┌────────────────┐    ┌────────────────┐
         │ Payment Service│    │  Stock Service │
         │  @KafkaListener│    │  @KafkaListener│
         └────────┬───────┘    └────────┬───────┘
                  │                     │
         ┌────────┴────────┐   ┌────────┴────────┐
         │  Try-Catch DLQ  │   │  Try-Catch DLQ  │
         │   (Manual)      │   │   (Manual)      │
         └────────┬────────┘   └────────┬────────┘
                  │                     │
                  ▼                     ▼
         ┌─────────────────┐   ┌─────────────────┐
         │orders.payment.DLQ│   │orders.stock.DLQ│
         └─────────────────┘   └─────────────────┘

                  ┌────────────────┐
                  │ Order Service  │
                  │ Kafka Streams  │
                  │     Join       │
                  └────────┬───────┘
                           │
                  ┌────────┴────────┐
                  │  Branch on null │
                  │  (Stream DLQ)   │
                  └────────┬────────┘
                           │
                           ▼
                  ┌─────────────────┐
                  │orders.join.DLQ  │
                  └─────────────────┘
```

---

## 🔧 Implementation Details

### 1. Payment Service DLQ (Consumer-Level)

**File**: `payment-service/src/main/java/com/example/payment/PaymentApp.java`

**Approach**: Manual try-catch with metadata enrichment

```java
@KafkaListener(id = "orders", topics = "orders", groupId = "payment")
public void onEvent(Order o) {
    try {
        // Process order
        orderManageService.reserve(o);
    } catch (Exception e) {
        sendToDLQ(o, e);  // Send to orders.payment.DLQ
    }
}
```

**DLQ Message Structure**:
```json
{
  "originalOrder": {...},
  "errorMessage": "No value present",
  "errorClass": "java.util.NoSuchElementException",
  "timestamp": 1704729600000,
  "retryCount": 0,
  "service": "payment"
}
```

**Benefits**:
- ✅ Full control over error handling
- ✅ Rich error metadata
- ✅ Custom retry logic possible
- ✅ Service-specific DLQ

---

### 2. Order Service DLQ (Stream-Level)

**File**: `order-service/src/main/java/com/example/order/OrderApp.java`

**Approach**: Kafka Streams branching on join failures

```java
Map<String, KStream<Long, Order>> branches = paymentStream
    .leftJoin(stockStream, ...)
    .split()
    .branch((k, v) -> v != null, Branched.as("success"))
    .branch((k, v) -> v == null, Branched.as("dlq"))
    .noDefaultBranch();

// Success path
branches.get("success").to("orders");

// DLQ path
branches.get("dlq").to("orders.join.DLQ");
```

**Triggers**:
- Orphaned orders (one side missing in join)
- Join window timeout (10 seconds)
- Processing exceptions

**Benefits**:
- ✅ High throughput
- ✅ Native Kafka Streams integration
- ✅ Automatic join failure handling

---

### 3. Stock Service DLQ (Future Enhancement)

**Status**: Template provided, can be implemented same as Payment Service

---

## 📊 DLQ Topics

| Topic Name | Purpose | Partitions | Retention |
|------------|---------|------------|-----------|
| `orders.payment.DLQ` | Payment processing failures | 3 | Default |
| `orders.stock.DLQ` | Stock processing failures | 3 | Default |
| `orders.join.DLQ` | Stream join failures | 3 | Default |
| `payment-orders.DLQ` | Generic payment DLQ | 3 | Default |
| `stock-orders.DLQ` | Generic stock DLQ | 3 | Default |

---

## 🧪 Testing Scenarios

### Scenario Matrix

| Scenario | Trigger | Expected DLQ | Test Command |
|----------|---------|--------------|--------------|
| **Valid Order** | Normal flow | None | `curl POST /orders {valid}` |
| **Invalid Customer** | `NoSuchElementException` | `orders.payment.DLQ` | `./test-dlq-scenarios.sh` #2 |
| **Invalid Product** | `NoSuchElementException` | `orders.stock.DLQ` | `./test-dlq-scenarios.sh` #3 |
| **Orphaned Payment** | Join timeout | `orders.join.DLQ` | `./test-dlq-scenarios.sh` #5 |
| **High Balance** | Business rejection | None (graceful) | Order with price > balance |

---

## 🛠️ Testing Tools

### 1. Create DLQ Topics
```bash
./create-dlq-topics.sh
```

### 2. Quick Test Suite
```bash
./quick-test-dlq.sh
```
Runs automated test scenarios and shows results.

### 3. Interactive Testing
```bash
./test-dlq-scenarios.sh
```
Menu-driven test scenario selection.

### 4. Monitor DLQ
```bash
./monitor-dlq.sh
```
Real-time DLQ message consumption.

### 5. Check Statistics
```bash
./check-dlq-stats.sh
```
Shows message counts per DLQ topic.

---

## 📈 Monitoring

### Service Logs

**Payment Service**:
```bash
grep -E "DLQ|Failed|Error" payment-service.log
```

**Order Service**:
```bash
grep -E "DLQ|join|timeout" order-service.log
```

### Kafka Topics

**List all DLQ topics**:
```bash
podman exec redpanda rpk topic list | grep DLQ
```

**Describe topic**:
```bash
podman exec redpanda rpk topic describe orders.payment.DLQ
```

**Consume messages**:
```bash
podman exec redpanda rpk topic consume orders.payment.DLQ \
  --brokers localhost:61429 \
  --format json
```

---

## 🔄 Retry Logic (Optional)

**File**: `payment-service/src/main/java/com/example/payment/service/DLQRetryService.java`

**Features**:
- Exponential backoff
- Max retry count (3)
- Retry count tracking
- Permanent DLQ after max retries

**Enable**:
Already implemented and listening to `orders.payment.DLQ`.

---

## ⚠️ Common Issues

### Issue 1: No Messages in DLQ
**Symptoms**: Errors logged but DLQ empty

**Solutions**:
1. Check KafkaTemplate injection in PaymentApp
2. Verify DLQ topics exist: `./create-dlq-topics.sh`
3. Check for "Failed to send to DLQ" in logs

### Issue 2: Join DLQ Has Valid Orders
**Symptoms**: Legitimate orders in `orders.join.DLQ`

**Solutions**:
1. Increase join window: `JoinWindows.of(Duration.ofSeconds(30))`
2. Check service processing time
3. Verify partition alignment (all 3 topics have 3 partitions)

### Issue 3: DLQ Consumer Not Working
**Symptoms**: Messages in DLQ not being processed

**Solutions**:
1. Check `DLQRetryService` is enabled
2. Verify consumer group: `rpk group describe payment-dlq-retry`
3. Check application logs

---

## 🚀 Next Steps

### Production Enhancements

1. **Alerting**
   - Prometheus metrics for DLQ counts
   - Grafana dashboards
   - Email/Slack alerts on DLQ threshold

2. **DLQ Management UI**
   - Web interface to view DLQ messages
   - Manual replay capability
   - Search and filter

3. **Persistent Storage**
   - Archive DLQ to database
   - Long-term analysis
   - Compliance/audit trail

4. **Circuit Breaker**
   - Detect repeated failures
   - Prevent cascade failures
   - Auto-recovery

5. **Dead Letter Store**
   - PostgreSQL/MongoDB for permanent failures
   - REST API for DLQ management

---

## 📚 Resources

- **Testing Guide**: `DLQ-TESTING-GUIDE.md` - Comprehensive testing instructions
- **Scripts**: `*.sh` - Automation tools
- **Code**: 
  - Payment DLQ: `payment-service/.../PaymentApp.java`
  - Order DLQ: `order-service/.../OrderApp.java`
  - DLQ Wrapper: `base-domain/.../OrderDLQWrapper.java`
  - Retry Service: `payment-service/.../DLQRetryService.java`

---

## ✅ Implementation Checklist

- [x] DLQ topics defined
- [x] Payment service DLQ implemented
- [x] Order service stream DLQ implemented
- [x] DLQ wrapper class created
- [x] Error metadata enrichment
- [x] Retry service implemented
- [x] Testing scripts created
- [x] Documentation completed
- [ ] Stock service DLQ (optional)
- [ ] Production monitoring (future)
- [ ] DLQ management UI (future)

---

**Version**: 1.0  
**Last Updated**: January 2026  
**Maintainer**: Kafka Microservice Demo Team

