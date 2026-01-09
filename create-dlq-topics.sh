#!/bin/bash

# Script to create all DLQ topics for testing

KAFKA_BROKER="localhost:61429"

echo "Creating DLQ topics..."
echo ""

# Function to create topic
create_topic() {
    local topic=$1
    local partitions=$2
    
    echo "Creating topic: $topic (partitions: $partitions)"
    podman exec -it redpanda rpk topic create "$topic" \
        --brokers "$KAFKA_BROKER" \
        --partitions "$partitions" || echo "Topic $topic may already exist"
}

# Create DLQ topics
create_topic "orders.payment.DLQ" 3
create_topic "orders.stock.DLQ" 3
create_topic "orders.join.DLQ" 3
create_topic "payment-orders.DLQ" 3
create_topic "stock-orders.DLQ" 3

echo ""
echo "Listing all topics:"
podman exec -it redpanda rpk topic list --brokers "$KAFKA_BROKER"

echo ""
echo "✅ DLQ topics created successfully!"

