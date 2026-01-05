#!/bin/bash

# Start Kafka/Redpanda using Podman Compose or Podman directly

echo "Starting Redpanda with Podman..."

# Check if podman-compose is available
if command -v podman-compose &> /dev/null; then
    echo "Using podman-compose..."
    podman-compose up -d
else
    echo "Using podman directly..."
    podman run -d \
        --name redpanda \
        --rm \
        -p 61429:61429 \
        -p 9092:9092 \
        -p 9644:9644 \
        docker.redpanda.com/redpandadata/redpanda:latest \
        redpanda start \
        --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:61429 \
        --advertise-kafka-addr internal://redpanda:9092,external://localhost:61429 \
        --smp 1 \
        --reserve-memory 0M \
        --mode dev-container \
        --default-log-level=info
fi

echo ""
echo "Waiting for Redpanda to be ready..."
sleep 10

echo ""
echo "✅ Redpanda is starting!"
echo ""
echo "Kafka broker available at: localhost:61429"
echo "Admin API available at: http://localhost:9644"
echo ""
echo "Check status with: podman ps"
echo "View logs with: podman logs -f redpanda"
echo "Stop with: ./stop-kafka.sh"

