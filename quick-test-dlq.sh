#!/bin/bash

# Quick start script for DLQ testing

echo "========================================"
echo "  DLQ Quick Test"
echo "========================================"
echo ""

# Step 1: Check if Kafka is running
echo "Step 1: Checking if Kafka/Redpanda is running..."
if ! podman ps | grep -q redpanda; then
    echo "❌ Kafka/Redpanda is not running!"
    echo "   Starting Kafka..."
    ./start-kafka.sh
    sleep 5
else
    echo "✅ Kafka/Redpanda is running"
fi
echo ""

# Step 2: Create DLQ topics
echo "Step 2: Creating DLQ topics..."
./create-dlq-topics.sh 2>/dev/null
echo ""

# Step 3: Check services
echo "Step 3: Checking if services are running..."
if ! curl -s http://localhost:8080/actuator/health > /dev/null 2>&1; then
    echo "⚠️  Order service (port 8080) is not responding"
    echo "   Please start: cd order-service && mvn spring-boot:run"
fi

if ! curl -s http://localhost:8091/actuator/health > /dev/null 2>&1; then
    echo "⚠️  Payment service (port 8091) is not responding"
    echo "   Please start: cd payment-service && mvn spring-boot:run"
fi

if ! curl -s http://localhost:8092/actuator/health > /dev/null 2>&1; then
    echo "⚠️  Stock service (port 8092) is not responding"
    echo "   Please start: cd stock-service && mvn spring-boot:run"
fi
echo ""

# Step 4: Run test scenarios
echo "========================================"
echo "Running DLQ Test Scenarios"
echo "========================================"
echo ""

echo "📝 Test 1: Valid order (baseline)..."
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":1,"productId":1,"productCount":2,"price":50,"status":"NEW"}' \
  > /dev/null 2>&1
sleep 1
echo "✅ Completed"

echo ""
echo "📝 Test 2: Invalid customer ID (should trigger payment DLQ)..."
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":999999,"productId":1,"productCount":2,"price":50,"status":"NEW"}' \
  > /dev/null 2>&1
sleep 2
echo "✅ Completed"

echo ""
echo "📝 Test 3: Invalid product ID (should trigger stock DLQ)..."
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":1,"productId":999999,"productCount":2,"price":50,"status":"NEW"}' \
  > /dev/null 2>&1
sleep 2
echo "✅ Completed"

echo ""
echo "📝 Test 4: Orphaned payment order (should trigger join DLQ after timeout)..."
echo '{"id":888,"customerId":1,"productId":1,"productCount":2,"price":50,"status":"ACCEPT","source":"payment"}' | \
podman exec -i redpanda rpk topic produce payment-orders \
  --brokers localhost:61429 \
  --key "888" \
  --partition 0 > /dev/null 2>&1
echo "✅ Completed (will timeout in 10 seconds)"

echo ""
echo "========================================"
echo "Test Results"
echo "========================================"
sleep 3

echo ""
echo "DLQ Message Counts:"
./check-dlq-stats.sh

echo ""
echo "========================================"
echo "Next Steps:"
echo "========================================"
echo ""
echo "1. Monitor DLQ messages in real-time:"
echo "   ./monitor-dlq.sh"
echo ""
echo "2. Check service logs for errors:"
echo "   tail -f order-service/target/logs/app.log | grep DLQ"
echo ""
echo "3. Run more test scenarios:"
echo "   ./test-dlq-scenarios.sh"
echo ""
echo "4. Read the full guide:"
echo "   cat DLQ-TESTING-GUIDE.md"
echo ""

