#!/bin/bash

echo "========================================="
echo "Creating Price and Delivery Topics"
echo "========================================="

# Check if Redpanda is running
if ! podman ps | grep -q redpanda; then
    echo "❌ Redpanda container is not running!"
    echo "Please start Redpanda first: ./start-kafka.sh"
    exit 1
fi

echo ""
echo "Creating price-updates topic..."
podman exec -it redpanda rpk topic create price-updates \
    --partitions 3 \
    --replicas 1

echo ""
echo "Creating orders.delivery.DLQ topic..."
podman exec -it redpanda rpk topic create orders.delivery.DLQ \
    --partitions 3 \
    --replicas 1

echo ""
echo "========================================="
echo "✅ Topics created successfully!"
echo "========================================="
echo ""
echo "Current topics:"
podman exec -it redpanda rpk topic list

