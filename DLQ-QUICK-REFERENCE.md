# DLQ Quick Reference Card

## 🚀 Quick Start (30 seconds)

```bash
./start-kafka.sh                 # Start Kafka
./create-dlq-topics.sh          # Create DLQ topics
./quick-test-dlq.sh             # Run automated tests
./monitor-dlq.sh                # Watch DLQ messages
```

---

## 📁 Files Changed

### New Files Created
- ✅ `base-domain/.../OrderDLQWrapper.java` - DLQ message wrapper
- ✅ `payment-service/.../DLQRetryService.java` - Retry logic
- ✅ `create-dlq-topics.sh` - Topic creation
- ✅ `monitor-dlq.sh` - Real-time monitoring
- ✅ `test-dlq-scenarios.sh` - Test scenarios
- ✅ `check-dlq-stats.sh` - Statistics
- ✅ `quick-test-dlq.sh` - Quick test suite
- ✅ `DLQ-TESTING-GUIDE.md` - Full guide
- ✅ `DLQ-OVERVIEW.md` - Architecture overview

### Modified Files
- ✅ `payment-service/.../PaymentApp.java` - Added DLQ handling
- ✅ `order-service/.../OrderApp.java` - Added stream DLQ

---

## 🎯 DLQ Topics

| Topic | Purpose |
|-------|---------|
| `orders.payment.DLQ` | Payment failures |
| `orders.stock.DLQ` | Stock failures |
| `orders.join.DLQ` | Join timeouts |

---

## 🧪 Test Commands

### Trigger Payment DLQ
```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":999999,"productId":1,"productCount":5,"price":100,"status":"NEW"}'
```

### Trigger Join DLQ
```bash
echo '{"id":999,"customerId":1,"productId":1,"productCount":5,"price":100,"status":"ACCEPT","source":"payment"}' | \
podman exec -i redpanda rpk topic produce payment-orders \
  --brokers localhost:61429 --key "999" --partition 0
```

### Monitor DLQ
```bash
./monitor-dlq.sh  # Interactive
# or
podman exec redpanda rpk topic consume orders.payment.DLQ \
  --brokers localhost:61429 --format json
```

---

## 🔍 Debugging

### Check DLQ Message Count
```bash
./check-dlq-stats.sh
```

### View Logs
```bash
# Payment service
tail -f payment-service.log | grep DLQ

# Order service  
tail -f order-service.log | grep -E "DLQ|join"
```

### Verify Topics Exist
```bash
podman exec redpanda rpk topic list | grep DLQ
```

---

## 🔄 Retry Flow

1. **First Attempt**: Consumer processes message
2. **On Error**: Send to DLQ with metadata
3. **DLQRetryService**: Picks up from DLQ
4. **Exponential Backoff**: 1s, 2s, 4s delays
5. **Max Retries**: 3 attempts
6. **Final**: Permanent DLQ or alert

---

## 📊 Key Metrics to Monitor

- DLQ message count (should be low)
- DLQ consumer lag
- Error rate per service
- Retry success rate
- Join timeout frequency

---

## ⚡ Common Scenarios

| Scenario | DLQ | Reason |
|----------|-----|--------|
| Invalid customer ID | `orders.payment.DLQ` | NoSuchElementException |
| Invalid product ID | `orders.stock.DLQ` | NoSuchElementException |
| Orphaned order | `orders.join.DLQ` | Join timeout |
| Insufficient balance | None | Business logic (graceful) |
| Database down | `orders.payment.DLQ` | Connection error |

---

## 🛠️ Troubleshooting

### No DLQ Messages Despite Errors
1. Check KafkaTemplate injection
2. Verify topics exist: `./create-dlq-topics.sh`
3. Check logs: `grep "Failed to send to DLQ"`

### Too Many Join DLQ Messages
1. Increase join window (currently 10s)
2. Check service latency
3. Verify partition count matches

### DLQ Consumer Not Processing
1. Check `DLQRetryService` logs
2. Verify consumer group active
3. Check Kafka connectivity

---

## 📞 Support

- **Full Guide**: `DLQ-TESTING-GUIDE.md`
- **Architecture**: `DLQ-OVERVIEW.md`
- **API Docs**: `API-ENDPOINTS.md`

---

**Quick Tip**: Run `./quick-test-dlq.sh` first to verify everything works!

