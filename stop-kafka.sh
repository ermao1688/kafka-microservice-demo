#!/bin/bash

# Stop Kafka/Redpanda

echo "Stopping Redpanda..."

# Check if podman-compose is available and was used
if command -v podman-compose &> /dev/null && [ -f docker-compose.yml ]; then
    if podman-compose ps | grep -q redpanda; then
        echo "Using podman-compose..."
        podman-compose down
        exit 0
    fi
fi

# Otherwise use podman directly
if podman ps | grep -q redpanda; then
    echo "Using podman directly..."
    podman stop redpanda
    echo "✅ Redpanda stopped!"
else
    echo "⚠️  Redpanda container is not running"
fi

