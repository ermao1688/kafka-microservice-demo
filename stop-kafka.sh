#!/bin/bash

# Stop Kafka/Redpanda and Redis

echo "Stopping services..."

# Check if podman-compose is available and was used
if command -v podman-compose &> /dev/null && [ -f docker-compose.yml ]; then
    if podman-compose ps | grep -q -E "redpanda|redis"; then
        echo "Using podman-compose..."
        podman-compose down
        exit 0
    fi
fi

# Otherwise use podman directly
STOPPED=0

if podman ps | grep -q redpanda; then
    echo "Stopping Redpanda..."
    podman stop redpanda
    echo "✅ Redpanda stopped!"
    STOPPED=1
fi

if podman ps | grep -q redis; then
    echo "Stopping Redis..."
    podman stop redis
    echo "✅ Redis stopped!"
    STOPPED=1
fi

if [ $STOPPED -eq 0 ]; then
    echo "⚠️  No services are currently running"
fi

echo ""
echo "All services stopped."
