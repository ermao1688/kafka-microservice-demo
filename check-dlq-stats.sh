#!/bin/bash

# Script to check DLQ statistics

KAFKA_BROKER="localhost:61429"

echo "==================================="
echo "DLQ Statistics"
echo "==================================="
echo ""

# Function to get message count for a topic
get_message_count() {
    local topic=$1
    echo -n "Checking $topic... "
    
    # Try to consume from the beginning and count messages (with timeout)
    # This uses --num with a large number and --offset start to count all messages
    local count=$(timeout 2s podman exec redpanda rpk topic consume "$topic" \
        --brokers "$KAFKA_BROKER" \
        --offset start \
        --num 10000 \
        --format '%p\n' 2>/dev/null | wc -l)
    
    echo "Messages: $count"
}

# Check all DLQ topics
get_message_count "orders.payment.DLQ"
get_message_count "orders.stock.DLQ"
get_message_count "orders.join.DLQ"
get_message_count "payment-orders.DLQ"
get_message_count "stock-orders.DLQ"

echo ""
echo "Detailed topic information:"
echo "-----------------------------------"
podman exec redpanda rpk topic list \
    --brokers "$KAFKA_BROKER" 2>/dev/null | \
    grep -E "DLQ|TOPIC"

echo ""
echo "✅ Statistics retrieved!"
echo ""
echo "To consume messages from a DLQ, run: ./monitor-dlq.sh"

