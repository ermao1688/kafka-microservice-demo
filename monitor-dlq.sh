#!/bin/bash

# Script to monitor DLQ topics in real-time

KAFKA_BROKER="localhost:61429"

echo "==================================="
echo "DLQ Monitoring Tool"
echo "==================================="
echo ""
echo "Select which DLQ to monitor:"
echo "1) orders.payment.DLQ"
echo "2) orders.stock.DLQ"
echo "3) orders.join.DLQ"
echo "4) All DLQ topics"
echo ""
read -p "Enter choice [1-4]: " choice

case $choice in
    1)
        TOPIC="orders.payment.DLQ"
        ;;
    2)
        TOPIC="orders.stock.DLQ"
        ;;
    3)
        TOPIC="orders.join.DLQ"
        ;;
    4)
        echo ""
        echo "Monitoring all DLQ topics (press Ctrl+C to stop)..."
        echo "=================================================="
        podman exec -it redpanda rpk topic consume \
            --brokers "$KAFKA_BROKER" \
            "orders.payment.DLQ|orders.stock.DLQ|orders.join.DLQ" \
            --format json
        exit 0
        ;;
    *)
        echo "Invalid choice"
        exit 1
        ;;
esac

echo ""
echo "Monitoring $TOPIC (press Ctrl+C to stop)..."
echo "=================================================="
podman exec -it redpanda rpk topic consume \
    --brokers "$KAFKA_BROKER" \
    "$TOPIC" \
    --format json

