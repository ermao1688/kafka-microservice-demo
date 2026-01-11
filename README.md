# Kafka Microservice Demo

A multi-module Maven microservices project demonstrating distributed transaction patterns (Saga) using Kafka Streams and Spring Boot.

## Architecture

This project implements an event-driven order processing system with five microservices:

- **order-service** (port: 8080) - Order orchestration using Kafka Streams
- **payment-service** (port: 8091) - Payment processing and customer accounts
- **stock-service** (port: 8092) - Inventory management
- **price-service** (port: 8093) - **NEW** - Price management with versioning and discounts
- **delivery-service** (port: 8094) - **NEW** - Order fulfillment and delivery tracking

### Saga Pattern Implementation

The system uses a choreography-based Saga pattern with:
1. **Reserve Phase**: Both payment and stock services reserve resources
2. **Confirm Phase**: If both accept → finalize transaction
3. **Rollback Phase**: If one rejects → compensate by releasing reserved resources

## Prerequisites

- Java 17+
- Maven 3.6+
- Podman Desktop (Docker alternative)

## Setup and Running

### 1. Start Kafka/Redpanda with Podman

Make sure Podman Desktop is running, then:

```bash
# Start Redpanda
./start-kafka.sh

# Check if it's running
podman ps

# View logs
podman logs -f redpanda
```

The script will start Redpanda with the following endpoints:
- **Kafka Broker**: `localhost:61429` (main endpoint for your services)
- **Admin API**: `http://localhost:9644` (for monitoring and management)

### 2. Build the Project

```bash
mvn clean install
```

### 3. Start the Microservices

Open five terminal windows:

**Terminal 1 - Order Service:**
```bash
cd order-service
mvn spring-boot:run
```

**Terminal 2 - Payment Service:**
```bash
cd payment-service
mvn spring-boot:run
```

**Terminal 3 - Stock Service:**
```bash
cd stock-service
mvn spring-boot:run
```

**Terminal 4 - Price Service:**
```bash
cd price-service
mvn spring-boot:run
```

**Terminal 5 - Delivery Service:**
```bash
cd delivery-service
mvn spring-boot:run
```

### 4. Test the System

**Create a single order:**
```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 1,
    "productCount": 2,
    "price": 200,
    "status": "NEW"
  }'
```

**Generate 100 test orders:**
```bash
curl -X POST http://localhost:8080/orders/generate
```

**View all orders:**
```bash
curl http://localhost:8080/orders
```

### 5. Stop Everything

```bash
# Stop Redpanda
./stop-kafka.sh

# Stop microservices (Ctrl+C in each terminal)
```

## Kafka Topics

The system uses three main topics:

- `orders` - Main order events (3 partitions, compacted)
- `payment-orders` - Payment service responses (3 partitions)
- `stock-orders` - Stock service responses (3 partitions)

**New topics:**
- `price-updates` - Price change events (3 partitions)

### Dead Letter Queue (DLQ) Topics

The system implements comprehensive DLQ handling:

- `orders.payment.DLQ` - Payment processing failures
- `orders.stock.DLQ` - Stock processing failures
- `orders.join.DLQ` - Stream join failures/timeouts
- `orders.delivery.DLQ` - **NEW** - Delivery processing failures

**🧪 Test DLQ functionality:**
```bash
./create-dlq-topics.sh    # Create DLQ topics
./create-price-topics.sh  # Create price and delivery topics
./quick-test-dlq.sh       # Run automated DLQ tests
./monitor-dlq.sh          # Monitor DLQ messages
```

**📚 Learn more:**
- [DLQ Quick Reference](DLQ-QUICK-REFERENCE.md) - Quick commands
- [DLQ Testing Guide](DLQ-TESTING-GUIDE.md) - Comprehensive testing
- [DLQ Overview](DLQ-OVERVIEW.md) - Architecture details
- [Price & Delivery Architecture](PRICE-DELIVERY-ARCHITECTURE.md) - **NEW** - Price and Delivery services

## Order Status Flow

```
NEW → ACCEPT (both services) → CONFIRMED
NEW → REJECT (one/both services) → REJECTED or ROLLBACK
```

**Status Values:**
- `NEW` - Initial order
- `ACCEPT` - Service approved and reserved resources
- `REJECT` - Service rejected (insufficient funds/stock)
- `CONFIRMED` - Transaction completed successfully
- `ROLLBACK` - Partial failure, compensation needed

## Project Structure

```
kafka-microservice-demo/
├── base-domain/              # Shared domain models (Order, Price, Delivery classes)
├── order-service/            # Kafka Streams orchestrator
│   ├── OrderApp.java         # Stream topology & topic definitions
│   ├── OrderController.java  # REST API endpoints
│   ├── OrderGeneratorService.java  # Test data generation (uses Price Service)
│   └── OrderManageService.java     # Saga coordination logic
├── payment-service/          # Payment processing
│   ├── PaymentApp.java       # Kafka consumer
│   ├── Customer.java         # JPA entity
│   ├── CustomerRepository.java
│   └── OrderManageService.java     # Reserve/confirm logic (uses price snapshots)
├── stock-service/            # Inventory management
│   ├── StockApp.java         # Kafka consumer
│   ├── Product.java          # JPA entity
│   ├── ProductRepository.java
│   └── OrderManageService.java     # Reserve/confirm logic
├── price-service/            # NEW - Price management
│   ├── PriceApp.java         # Spring Boot app with price initialization
│   ├── PriceEntity.java      # JPA entity with versioning
│   ├── PriceRepository.java
│   ├── PriceManageService.java     # Price updates, discounts, markdowns
│   └── PriceController.java        # REST API for price operations
└── delivery-service/         # NEW - Order fulfillment
    ├── DeliveryApp.java      # Kafka consumer (only CONFIRMED orders)
    ├── DeliveryEntity.java   # JPA entity
    ├── DeliveryRepository.java
    ├── DeliveryManageService.java  # Delivery creation and status updates
    └── DeliveryController.java     # REST API for delivery operations
```

## Monitoring with rpk (Optional)

If you want to use `rpk` CLI with Podman:

```bash
# Set Docker host to use Podman
export DOCKER_HOST="unix://$(podman machine inspect podman-machine-default --format '{{.ConnectionInfo.PodmanSocket.Path}}')"

# Or add an alias
alias docker=podman
```

Then you can use rpk commands:
```bash
rpk topic list
rpk topic consume orders
rpk cluster info
```

## Alternative: Using podman-compose

If you have `podman-compose` installed:

```bash
# Start
podman-compose up -d

# Stop
podman-compose down

# View logs
podman-compose logs -f
```

## Troubleshooting

**Podman machine not running:**
```bash
podman machine start
podman machine list
```

**Connection refused to Kafka:**
- Check if Redpanda is running: `podman ps`
- Check logs: `podman logs redpanda`
- Verify port 61429 is exposed: `podman port redpanda`

**Services can't connect:**
- Ensure all services use `127.0.0.1:61429` in `application.yml`
- Check if Podman machine networking is working

**Clean state:**
```bash
# Remove Redpanda container and volumes
podman stop redpanda
podman rm redpanda
podman volume prune
```

## Technologies Used

- Spring Boot 3.0.1
- Spring Kafka
- Kafka Streams
- Apache Kafka / Redpanda
- Spring Data JPA
- H2 Database (in-memory)
- Lombok
- DataFaker
- Maven

## License

This is a demonstration project for learning purposes.

