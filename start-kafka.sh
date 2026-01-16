#!/bin/bash

# Start Kafka/Redpanda and Redis using Podman Compose or Podman directly

echo "Starting Redpanda and Redis with Podman..."

# Check if podman-compose is available
if command -v podman-compose &> /dev/null; then
    echo "Using podman-compose..."
    podman-compose up -d
else
    echo "Using podman directly..."
    
    # Start Redpanda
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
    
    # Start Redis
    podman run -d \
        --name redis \
        --rm \
        -p 6379:6379 \
        -v redis-data:/data \
        redis:7-alpine \
        redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy allkeys-lru
fi

echo ""
echo "Waiting for services to be ready..."
sleep 10

echo ""
echo "✅ Services are starting!"
echo ""
echo "Redpanda:"
echo "  - Kafka broker: localhost:61429"
echo "  - Admin API: http://localhost:9644"
echo ""
echo "Redis:"
echo "  - Server: localhost:6379"
echo ""
echo "Commands:"
echo "  - Check status: podman ps"
echo "  - View Redpanda logs: podman logs -f redpanda"
echo "  - View Redis logs: podman logs -f redis"
echo "  - Monitor Redis: podman exec -it redis redis-cli MONITOR"
echo "  - Check Redis keys: podman exec -it redis redis-cli KEYS '*'"
echo "  - Stop services: ./stop-kafka.sh"
echo ""
echo "Test Redis cache:"
echo "  ./test-redis-cache.sh"
echo ""
echo "Monitor cache performance:"
echo "  ./monitor-redis-cache.sh"
echo ""
