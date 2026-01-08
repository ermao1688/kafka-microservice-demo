# Podman Setup Guide

This project uses **Podman** instead of Docker Desktop for running Kafka/Redpanda.

## Prerequisites

1. **Podman Desktop** installed and running
2. **Podman machine** started

## Quick Start

### 1. Ensure Podman Machine is Running

```bash
# Check status
podman machine list

# Start if needed
podman machine start podman-machine-default

# Verify it's working
podman ps
```

### 2. Start Redpanda (Kafka)

```bash
./start-kafka.sh
```

This will start Redpanda with:
- **Kafka Broker**: `localhost:61429`
- **Admin API**: `http://localhost:9644`

### 3. Verify Redpanda is Running

```bash
# Check container status
podman ps

# View logs
podman logs -f redpanda

# Should see: "Successfully started Redpanda!"
```

### 4. Build and Run Your Services

```bash
# Build all modules
mvn clean install

# Terminal 1: Order Service
cd order-service
mvn spring-boot:run

# Terminal 2: Payment Service  
cd payment-service
mvn spring-boot:run

# Terminal 3: Stock Service
cd stock-service
mvn spring-boot:run
```

### 5. Test the System

```bash
# Create a test order
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 1,
    "productCount": 2,
    "price": 200,
    "status": "NEW"
  }'

# Generate 100 test orders
curl -X POST http://localhost:8080/orders/generate

# View all orders
curl http://localhost:8080/orders
```

### 6. Stop Everything

```bash
# Stop Redpanda
./stop-kafka.sh

# Or manually
podman stop redpanda

# Stop microservices (Ctrl+C in each terminal)
```

## Troubleshooting

### Podman machine not running
```bash
podman machine start podman-machine-default
```

### Container won't start (port conflicts)
```bash
# Check what's using the ports
lsof -i :61429
lsof -i :9092
lsof -i :9644

# Kill existing container
podman rm -f redpanda
```

### View detailed logs
```bash
podman logs redpanda

# Follow logs in real-time
podman logs -f redpanda
```

### Redpanda is running but services can't connect
- Verify Redpanda is healthy: `podman logs redpanda | grep "Successfully started"`
- Check ports are exposed: `podman port redpanda`
- Verify your services use `127.0.0.1:61429` in `application.yml`

### Clean restart
```bash
# Stop and remove everything
podman stop redpanda
podman rm redpanda
podman volume prune

# Start fresh
./start-kafka.sh
```

## Using rpk CLI with Podman

If you want to use `rpk` commands with Podman:

### Option 1: Set DOCKER_HOST
```bash
export DOCKER_HOST="unix://$(podman machine inspect podman-machine-default --format '{{.ConnectionInfo.PodmanSocket.Path}}')"

# Now rpk container commands should work
rpk container status
```

### Option 2: Use rpk inside the container
```bash
podman exec -it redpanda rpk cluster info
podman exec -it redpanda rpk topic list
podman exec -it redpanda rpk topic create my-topic
podman exec -it redpanda rpk topic consume orders
```

### Option 3: Install Podman Docker compatibility helper
```bash
sudo /usr/local/Cellar/podman/5.2.2/bin/podman-mac-helper install
podman machine stop
podman machine start
```

## Alternative: Using podman-compose

If you have `podman-compose` installed:

```bash
# Install podman-compose if needed
brew install podman-compose

# Start
podman-compose up -d

# Stop
podman-compose down

# View logs
podman-compose logs -f redpanda
```

## Key Differences from Docker

1. **No daemon**: Podman runs daemonless (more secure)
2. **Rootless by default**: Containers run without root privileges
3. **Machine required on macOS**: Uses a Linux VM (`podman machine`)
4. **Podman ≈ Docker**: Most Docker commands work with Podman
5. **Drop-in replacement**: Use `alias docker=podman` if needed

## Monitoring Your Cluster

### Check cluster health
```bash
curl http://localhost:9644/v1/cluster/health_overview
```

### List topics
```bash
curl http://localhost:9644/v1/topics
```

### View container stats
```bash
podman stats redpanda
```

## Next Steps

Once everything is running:
1. Check logs to see the Saga pattern in action
2. Try creating orders that will be rejected (insufficient funds/stock)
3. Monitor the Kafka topics to see the event flow
4. Explore the KTable state store via the REST API

Happy coding! 🚀



