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
    
    # Get high water marks for all partitions
    podman exec redpanda rpk topic describe "$topic" \
        --brokers "$KAFKA_BROKER" 2>/dev/null | \
        grep -E "PARTITION|[0-9]" | \
        tail -n +2 | \
        awk '{sum+=$4} END {print "Messages:", sum}'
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

