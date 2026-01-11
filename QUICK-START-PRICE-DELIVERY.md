# Quick Start Guide - Price & Delivery Services

This guide helps you quickly get started with the new Price and Delivery services.

## Prerequisites

- Java 17+
- Maven 3.6+
- Podman Desktop running

## Quick Start (5 minutes)

### 1. Start Kafka (Terminal 0)

```bash
./start-kafka.sh
```

Wait until you see "Redpanda started successfully!"

### 2. Create Topics (Terminal 0)

```bash
./create-dlq-topics.sh      # Creates DLQ topics
./create-price-topics.sh    # Creates price-updates and delivery DLQ topics
```

### 3. Build Project (Terminal 0)

```bash
mvn clean compile
```

### 4. Start Services (5 separate terminals)

**Terminal 1 - Price Service (start FIRST!):**
```bash
cd price-service
mvn spring-boot:run
```

Wait until you see: "Initialized price for product 1-10"

**Terminal 2 - Order Service:**
```bash
cd order-service
mvn spring-boot:run
```

**Terminal 3 - Payment Service:**
```bash
cd payment-service
mvn spring-boot:run
```

**Terminal 4 - Stock Service:**
```bash
cd stock-service
mvn spring-boot:run
```

**Terminal 5 - Delivery Service:**
```bash
cd delivery-service
mvn spring-boot:run
```

### 5. Test the System (Terminal 0)

#### View Initial Prices

```bash
curl http://localhost:8093/prices
```

You should see products 1-10 with prices $110, $120, ..., $200.

#### Apply a Discount

```bash
# Apply 20% discount to product 1
curl -X POST "http://localhost:8093/prices/1/discount?discountPercentage=0.20"
```

Product 1 price should change from $110 to $88.

#### Generate Orders

```bash
curl -X POST http://localhost:8080/orders/generate
```

This generates 100 orders using the current prices.

#### Check Orders

```bash
curl http://localhost:8080/orders | jq '.'
```

Look for orders with:
- `priceSnapshot.effectivePrice`: The snapshotted price
- `priceSnapshot.priceVersion`: Version number
- `priceSnapshot.priceType`: "ORIGINAL" or "DISCOUNTED"

#### Check Deliveries

```bash
curl http://localhost:8094/deliveries | jq '.'
```

You should see delivery records for all CONFIRMED orders with status "PENDING" and cost $9.99.

## Verify Price Immutability

This is the key feature!

```bash
# 1. Note a product 1 order price (should be $88 if discounted)
curl http://localhost:8080/orders | jq '.[] | select(.productId == 1) | .priceSnapshot'

# 2. Change product 1 price to $150
curl -X POST "http://localhost:8093/prices/1/original?price=150"

# 3. Check the order again - price should STILL be $88!
curl http://localhost:8080/orders | jq '.[] | select(.productId == 1) | .priceSnapshot'
```

✅ **Success!** The order price remains $88 even though current price is now $150. This proves price immutability!

## Common Operations

### Price Operations

```bash
# Get current price
curl http://localhost:8093/prices/1

# Get price history
curl http://localhost:8093/prices/1/history

# Apply 30% discount
curl -X POST "http://localhost:8093/prices/2/discount?discountPercentage=0.30"

# Apply markdown (explicit price)
curl -X POST "http://localhost:8093/prices/3/markdown?markdownPrice=79.99"

# Revert to original
curl -X POST http://localhost:8093/prices/2/revert
```

### Delivery Operations

```bash
# Get all deliveries
curl http://localhost:8094/deliveries

# Get delivery for specific order
curl http://localhost:8094/deliveries/order/1

# Mark as dispatched
curl -X POST http://localhost:8094/deliveries/1/dispatch

# Mark as delivered
curl -X POST http://localhost:8094/deliveries/1/complete
```

### Order Operations

```bash
# Create single order
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "productId": 1,
    "productCount": 2,
    "status": "NEW"
  }'

# View all orders
curl http://localhost:8080/orders

# Generate 100 test orders
curl -X POST http://localhost:8080/orders/generate
```

## Architecture Flow

```
1. Price Service initializes prices (products 1-10)
2. Order Service fetches current price when creating order
3. Order Service snapshots price with version (immutable)
4. Payment Service uses snapshotted price from order
5. Stock Service reserves inventory (doesn't care about price)
6. Order Service joins payment + stock responses
7. Delivery Service creates delivery for CONFIRMED orders
```

## Key Differences from Before

### OLD Behavior (Before Price Service)
- Order had hardcoded price
- No price history
- No discounts/markdowns
- No price versioning

### NEW Behavior (With Price Service)
- Order fetches current price from Price Service
- Price is snapshotted with version
- Supports discounts (percentage) and markdowns (explicit price)
- Price changes don't affect existing orders
- Full price history maintained

## Monitoring

### View Kafka Topics

```bash
# Price updates
podman exec -it redpanda rpk topic consume price-updates

# Orders
podman exec -it redpanda rpk topic consume orders

# Delivery DLQ
podman exec -it redpanda rpk topic consume orders.delivery.DLQ
```

### Service Logs

Each service logs important events:
- **Price Service**: Price updates, discounts applied
- **Order Service**: Price snapshot captured
- **Payment Service**: Amount reserved/confirmed
- **Delivery Service**: Delivery created, status updates

## Troubleshooting

### "Price not found for product" error

**Cause:** Price Service initialized products 1-10, but order tried to use product 11+

**Fix:** Use productId 1-10, or add more products to Price Service initialization

### Orders show null priceSnapshot

**Cause:** Order Service couldn't connect to Price Service

**Fix:** 
1. Ensure Price Service is running (port 8093)
2. Start Price Service BEFORE Order Service
3. Check logs: `cd price-service && mvn spring-boot:run`

### No deliveries created

**Cause:** Orders might not be reaching "CONFIRMED" status

**Fix:**
1. Check if customers have enough funds (Payment Service)
2. Check if products have enough stock (Stock Service)
3. Only CONFIRMED orders create deliveries

### Port already in use

**Cause:** Service from previous run still running

**Fix:**
```bash
# Find and kill process on specific port
lsof -ti:8093 | xargs kill -9   # Price Service
lsof -ti:8094 | xargs kill -9   # Delivery Service
```

## Stop Everything

```bash
# Stop all services (Ctrl+C in each terminal)

# Stop Kafka
./stop-kafka.sh
```

## Next Steps

- Read [PRICE-DELIVERY-ARCHITECTURE.md](PRICE-DELIVERY-ARCHITECTURE.md) for detailed architecture
- Explore price versioning with history endpoint
- Test DLQ functionality with `./quick-test-dlq.sh`
- Implement custom delivery cost calculation

## Service Ports Reference

| Service | Port | Purpose |
|---------|------|---------|
| Order Service | 8080 | Order orchestration |
| Payment Service | 8091 | Payment processing |
| Stock Service | 8092 | Inventory management |
| Price Service | 8093 | Price management |
| Delivery Service | 8094 | Order fulfillment |
| Redpanda Admin | 9644 | Kafka admin UI |
| Kafka Broker | 61429 | Kafka connection |

## Success Checklist

✅ All 5 services started without errors  
✅ Prices visible at http://localhost:8093/prices  
✅ Orders have priceSnapshot field populated  
✅ Orders show totalAmount calculated from snapshot  
✅ Deliveries created for CONFIRMED orders  
✅ Price changes don't affect existing orders  
✅ Discount and markdown operations work  

If all checkmarks pass, you're ready to go! 🎉

