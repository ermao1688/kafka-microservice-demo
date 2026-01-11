# Price and Delivery Services Architecture

This document describes the Price Service and Delivery Service additions to the Kafka Microservice Demo project.

## Architecture Overview

### Services

The project now includes **5 microservices**:

1. **Order Service** (Port: 8080) - Orchestration using Kafka Streams
2. **Payment Service** (Port: 8091) - Payment processing
3. **Stock Service** (Port: 8092) - Inventory management
4. **Price Service** (Port: 8093) - **NEW** - Price management with versioning
5. **Delivery Service** (Port: 8094) - **NEW** - Order fulfillment and delivery

### Data Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│                         KAFKA EVENT BUS                              │
├─────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  price-updates ──┐  (published by Price Service)                    │
│                  │                                                    │
│  orders ─────────┼──→ Payment, Stock, Delivery services             │
│                  │                                                    │
│  payment-orders ─┼──→ Order Service (join)                          │
│  stock-orders ───┘                                                   │
│                                                                       │
└─────────────────────────────────────────────────────────────────────┘

Price Service          Order Service           Payment Service
     │                      │                         │
     │  1. Publish price    │                         │
     │─────────────────────→│                         │
     │                      │  2. Fetch current       │
     │                      │     price & snapshot    │
     │←─────────────────────│                         │
     │                      │                         │
     │                      │  3. Order with          │
     │                      │     price snapshot      │
     │                      │────────────────────────→│
     │                      │                         │
     │                      │  4. Use snapshotted     │
     │                      │     price (immutable)   │
     │                      │                         │
     
Delivery Service
     │
     │  5. Listen to CONFIRMED orders only
     │     (does NOT listen to price-updates)
     │
```

## Key Design Principles

### 1. Price Service

**Responsibilities:**
- Manages product prices independently
- Supports three price types:
  - **ORIGINAL**: Base price
  - **DISCOUNTED**: Percentage discount (e.g., 20% off)
  - **MARKDOWN**: Explicit markdown price
- Maintains price history with versioning
- Publishes price updates to `price-updates` topic

**Important:**
- Only Price Service calculates and updates prices
- Other services consume price events or snapshots
- Price changes do NOT affect existing orders

### 2. Order Service

**Responsibilities:**
- Fetches current price from Price Service at checkout
- **Snapshots price with version** for immutability
- Never recomputes price after order creation
- Price snapshot includes:
  - `priceVersion`: Version number for tracking
  - `effectivePrice`: Actual price at checkout
  - `priceType`: ORIGINAL, DISCOUNTED, or MARKDOWN
  - `snapshotTimestamp`: When price was captured

### 3. Payment Service

**Responsibilities:**
- Reads order price from Order's price snapshot ONLY
- **Never listens to price-updates topic**
- **Never queries Price Service directly**
- Payment is immutable once processed

### 4. Stock Service

**No changes needed:**
- Does not care about price at all
- Only manages inventory

### 5. Delivery Service (NEW)

**Responsibilities:**
- Listens to `orders` topic with consumer group `delivery`
- Only processes CONFIRMED orders
- Creates delivery records with constant cost ($9.99)
- **Does NOT listen to price-updates topic**
- Has its own DLQ: `orders.delivery.DLQ`

## Domain Models

### PriceSnapshot (Embedded in Order)

```java
@Data
public class PriceSnapshot {
    private Long priceVersion;          // For tracking
    private BigDecimal effectivePrice;  // Actual price
    private PriceType priceType;        // ORIGINAL/DISCOUNTED/MARKDOWN
    private Long snapshotTimestamp;     // When captured
}
```

### Updated Order

```java
@Data
public class Order {
    private Long id;
    private Long customerId;
    private Long productId;
    private int productCount;
    
    @Deprecated
    private int price;  // Kept for backward compatibility
    
    private PriceSnapshot priceSnapshot;  // NEW: Immutable price
    private BigDecimal totalAmount;       // NEW: Total = price * count
    
    private String status;
    private String source;
}
```

### Price

```java
@Data
public class Price {
    private Long productId;
    private Long priceVersion;
    private BigDecimal originalPrice;
    private PriceType priceType;
    private BigDecimal discountPercentage;  // For DISCOUNTED
    private BigDecimal markdownPrice;       // For MARKDOWN
    private BigDecimal effectivePrice;      // Calculated final price
    private Instant effectiveFrom;
    private Instant effectiveTo;
    private String createdBy;
    private Instant createdAt;
}
```

### Delivery

```java
@Data
public class Delivery {
    private Long id;
    private Long orderId;
    private Long customerId;
    private BigDecimal deliveryCost;
    private String deliveryAddress;
    private String status;  // PENDING, DISPATCHED, DELIVERED
    private Long estimatedDeliveryTime;
    private Long createdAt;
}
```

## Kafka Topics

### Existing Topics

- `orders` - Main order events (3 partitions, compacted)
- `payment-orders` - Payment service responses (3 partitions)
- `stock-orders` - Stock service responses (3 partitions)

### New Topics

- `price-updates` - Price change events (3 partitions)
- `orders.delivery.DLQ` - Delivery service DLQ (3 partitions)

### DLQ Topics (All Services)

- `orders.payment.DLQ` - Payment processing failures
- `orders.stock.DLQ` - Stock processing failures
- `orders.join.DLQ` - Stream join failures/timeouts
- `orders.delivery.DLQ` - **NEW** - Delivery processing failures

## API Endpoints

### Price Service (Port 8093)

```bash
# Get all current prices
GET /prices

# Get current price for a product
GET /prices/{productId}

# Get price history for a product
GET /prices/{productId}/history

# Update original price
POST /prices/{productId}/original?price=150.00

# Apply discount (percentage)
POST /prices/{productId}/discount?discountPercentage=0.20

# Apply markdown (explicit price)
POST /prices/{productId}/markdown?markdownPrice=99.99

# Revert to original price
POST /prices/{productId}/revert
```

### Delivery Service (Port 8094)

```bash
# Get all deliveries
GET /deliveries

# Get delivery by ID
GET /deliveries/{id}

# Get delivery by order ID
GET /deliveries/order/{orderId}

# Mark delivery as dispatched
POST /deliveries/{id}/dispatch

# Mark delivery as delivered
POST /deliveries/{id}/complete
```

### Order Service (Port 8080) - Unchanged

```bash
# Create an order (now snapshots price automatically)
POST /orders

# Generate 100 test orders (now uses Price Service)
POST /orders/generate

# View all orders
GET /orders
```

## Setup and Running

### 1. Build the Project

```bash
mvn clean install
```

### 2. Start Kafka

```bash
./start-kafka.sh
```

### 3. Create Topics

```bash
# Create DLQ topics (if not already done)
./create-dlq-topics.sh

# Create price and delivery topics
./create-price-topics.sh
```

### 4. Start All Services

Open **5 terminal windows**:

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

## Testing the Price and Delivery Flow

### 1. Check Initial Prices

Price Service initializes prices for products 1-10 on startup:

```bash
curl http://localhost:8093/prices
```

Expected output: Products 1-10 with prices $110, $120, $130, ..., $200

### 2. Apply Discount to Product 1

```bash
# Apply 20% discount
curl -X POST "http://localhost:8093/prices/1/discount?discountPercentage=0.20"
```

Product 1 price changes from $110 to $88 (20% off)

### 3. Create an Order

The order will snapshot the current (discounted) price:

```bash
curl -X POST http://localhost:8080/orders/generate
```

### 4. Verify Price Snapshot

```bash
curl http://localhost:8080/orders
```

Look for:
- `priceSnapshot.effectivePrice`: Should be $88 (discounted)
- `priceSnapshot.priceVersion`: Version number
- `priceSnapshot.priceType`: "DISCOUNTED"

### 5. Change Price Again

```bash
# Revert to original price
curl -X POST http://localhost:8093/prices/1/revert
```

Product 1 price changes back to $110

### 6. Verify Existing Orders Are NOT Affected

```bash
curl http://localhost:8080/orders
```

**Important:** Existing orders still show $88 (the snapshotted price), NOT $110!

This proves **price immutability** - orders never recompute prices.

### 7. Check Delivery Was Created

For CONFIRMED orders, delivery service automatically creates delivery records:

```bash
curl http://localhost:8094/deliveries
```

Expected: Delivery records with status "PENDING" and cost $9.99

### 8. Update Delivery Status

```bash
# Mark as dispatched
curl -X POST http://localhost:8094/deliveries/1/dispatch

# Mark as delivered
curl -X POST http://localhost:8094/deliveries/1/complete
```

## Price Versioning Example

```bash
# Initial state
GET /prices/1
# Response: version=1, price=$110, type=ORIGINAL

# Apply discount
POST /prices/1/discount?discountPercentage=0.20
# Response: version=2, price=$88, type=DISCOUNTED

# Apply markdown
POST /prices/1/markdown?markdownPrice=79.99
# Response: version=3, price=$79.99, type=MARKDOWN

# Revert to original
POST /prices/1/revert
# Response: version=4, price=$110, type=ORIGINAL

# View history
GET /prices/1/history
# Returns all 4 versions with timestamps
```

## Backward Compatibility

The system maintains backward compatibility:

1. **Order.price** field is marked `@Deprecated` but still populated
2. **Payment/Stock services** check for `totalAmount` first, fallback to `price`
3. **Old orders** without `priceSnapshot` still work with the deprecated `price` field

## Benefits of This Architecture

### 1. Price Immutability
- Orders capture price at checkout time
- Price changes don't affect existing orders
- Audit trail with price versioning

### 2. Service Isolation
- Price Service owns all price logic
- Payment/Stock services don't need price awareness
- Clear separation of concerns

### 3. Retail Industry Best Practices
- Supports discounts (percentage) and markdowns (explicit prices)
- Maintains price history
- Snapshots ensure regulatory compliance

### 4. Scalability
- Delivery service is independent
- Can scale delivery processing separately
- Constant delivery cost simplifies logic

## Monitoring

### View Price Updates

```bash
podman exec -it redpanda rpk topic consume price-updates
```

### View Delivery DLQ

```bash
podman exec -it redpanda rpk topic consume orders.delivery.DLQ
```

### Monitor All Topics

```bash
./monitor-dlq.sh
```

## Troubleshooting

### Price Service Not Starting

**Issue:** Price Service fails to connect to Price Service
**Solution:** Ensure Order Service starts AFTER Price Service is fully initialized

### Deliveries Not Created

**Issue:** No deliveries created for orders
**Solution:** 
- Check if orders reach "CONFIRMED" status
- Delivery Service only processes CONFIRMED orders
- Check Delivery Service logs

### Price Not Snapshotted

**Issue:** Orders show null priceSnapshot
**Solution:**
- Ensure Price Service is running (port 8093)
- Check Order Service can reach http://localhost:8093
- Verify product IDs 1-10 exist in Price Service

## Next Steps

Consider these enhancements:

1. **Dynamic Delivery Cost** - Calculate based on distance/weight
2. **Price Service Listeners** - Allow services to react to price changes for analytics
3. **Price Expiration** - Automatic price reversion after time period
4. **Multi-currency Support** - Handle different currencies
5. **Delivery Tracking** - Add real-time tracking updates

## References

- [DLQ Testing Guide](DLQ-TESTING-GUIDE.md)
- [Kafka Partitioning Guide](KAFKA-PARTITIONING.md)
- [API Endpoints](API-ENDPOINTS.md)

