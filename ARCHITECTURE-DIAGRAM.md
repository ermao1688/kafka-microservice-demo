# System Architecture Diagram - Complete View

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           KAFKA EVENT BUS (Redpanda)                         │
│                                                                               │
│  Topics:                                                                      │
│  ├── orders              (3 partitions, compacted)                           │
│  ├── payment-orders      (3 partitions, compacted)                           │
│  ├── stock-orders        (3 partitions, compacted)                           │
│  ├── price-updates       (3 partitions) [NEW]                                │
│  │                                                                            │
│  └── DLQ Topics:                                                              │
│      ├── orders.payment.DLQ                                                   │
│      ├── orders.stock.DLQ                                                     │
│      ├── orders.join.DLQ                                                      │
│      └── orders.delivery.DLQ [NEW]                                            │
└─────────────────────────────────────────────────────────────────────────────┘
                                       │
                                       │
        ┌──────────────────────────────┼──────────────────────────────┐
        │                              │                              │
        ▼                              ▼                              ▼
┌───────────────┐              ┌───────────────┐              ┌───────────────┐
│ Price Service │              │ Order Service │              │Payment Service│
│   Port 8093   │              │   Port 8080   │              │   Port 8091   │
│    [NEW]      │              │  [MODIFIED]   │              │  [MODIFIED]   │
└───────────────┘              └───────────────┘              └───────────────┘
│                              │                              │
│ • Publishes to               │ • Kafka Streams              │ • Consumer:    
│   price-updates              │ • Joins payment-orders       │   orders       
│                              │   + stock-orders             │ • Producer:    
│ • H2 Database:               │                              │   payment-orders
│   - PriceEntity              │ • Fetches prices from        │                
│   - Versioning               │   Price Service via REST     │ • Uses price   
│   - History                  │                              │   snapshot from 
│                              │ • KTable: orders             │   order (never 
│ REST API:                    │                              │   queries Price 
│  /prices                     │ • Creates price snapshot:    │   Service)     
│  /prices/{id}                │   - priceVersion             │                
│  /prices/{id}/discount       │   - effectivePrice           │ • H2 Database: 
│  /prices/{id}/markdown       │   - priceType                │   - Customer   
│  /prices/{id}/revert         │   - snapshotTimestamp        │                
│                              │                              │                
│ Price Types:                 │ • Price immutable            │                
│  - ORIGINAL                  │   after snapshot             │                
│  - DISCOUNTED (%)            │                              │                
│  - MARKDOWN ($)              │ REST API:                    │                
│                              │  /orders                     │                
│                              │  /orders/generate            │                
│                              │                              │                
└──────────────────────────────┴──────────────────────────────┴────────────────┘

                                       │
                                       │
        ┌──────────────────────────────┼──────────────────────────────┐
        │                              │                              │
        ▼                              ▼                              ▼
┌───────────────┐              ┌───────────────┐              ┌───────────────┐
│ Stock Service │              │Delivery Service│             │  External     │
│   Port 8092   │              │   Port 8094   │              │  Clients      │
│  [UNCHANGED]  │              │    [NEW]      │              └───────────────┘
└───────────────┘              └───────────────┘                      │
│                              │                                      │
│ • Consumer:                  │ • Consumer:                          │
│   orders                     │   orders                             │
│ • Producer:                  │   (CONFIRMED only)                   │
│   stock-orders               │                                      │
│                              │ • Does NOT listen to:                │
│ • Does NOT care              │   - price-updates                    │
│   about prices!              │                                      │
│                              │ • Creates deliveries                 │
│ • H2 Database:               │   with constant cost                 │
│   - Product                  │   ($9.99)                            │
│   - Inventory                │                                      │
│                              │ • H2 Database:                       │
│                              │   - DeliveryEntity                   │
│                              │                                      │
│                              │ REST API:                            │
│                              │  /deliveries                         │
│                              │  /deliveries/{id}                    │
│                              │  /deliveries/{id}/dispatch           │
│                              │  /deliveries/{id}/complete           │
│                              │                                      │
│                              │ Delivery Status:                     │
│                              │  PENDING → DISPATCHED → DELIVERED    │
└──────────────────────────────┴──────────────────────────────────────┘


════════════════════════════════════════════════════════════════════════════════
                              TYPICAL ORDER FLOW
════════════════════════════════════════════════════════════════════════════════

Step 1: PRICE INITIALIZATION (on startup)
─────────────────────────────────────────
Price Service initializes products 1-10 with base prices


Step 2: ORDER CREATION
─────────────────────────────────────────
Client                Order Service              Price Service
  │                         │                          │
  │  POST /orders           │                          │
  ├────────────────────────►│                          │
  │                         │                          │
  │                         │  GET /prices/{productId} │
  │                         ├─────────────────────────►│
  │                         │                          │
  │                         │  Return current price    │
  │                         │◄─────────────────────────┤
  │                         │  (version, effective)    │
  │                         │                          │
  │                         │ Create PriceSnapshot     │
  │                         │ (IMMUTABLE)              │
  │                         │                          │
  │  200 OK                 │                          │
  │◄────────────────────────┤                          │
  │  Order with snapshot    │                          │


Step 3: SAGA PATTERN EXECUTION
─────────────────────────────────────────
Order Service ──► Publish to "orders" topic with status=NEW

                    ┌─────────────────┐         ┌─────────────────┐
                    │ Payment Service │         │  Stock Service  │
                    └────────┬────────┘         └────────┬────────┘
                             │                           │
                    ┌────────▼────────┐         ┌────────▼────────┐
                    │ Reserve funds   │         │ Reserve items   │
                    │ (uses snapshot) │         │ (no price used) │
                    └────────┬────────┘         └────────┬────────┘
                             │                           │
                    ┌────────▼────────┐         ┌────────▼────────┐
                    │ Publish to      │         │ Publish to      │
                    │ payment-orders  │         │ stock-orders    │
                    └────────┬────────┘         └────────┬────────┘
                             │                           │
                             └───────────┬───────────────┘
                                         │
                                ┌────────▼────────┐
                                │ Order Service   │
                                │ Joins streams   │
                                └────────┬────────┘
                                         │
                                ┌────────▼────────┐
                                │ Both ACCEPT?    │
                                └────────┬────────┘
                                         │
                    ┌────────────────────┼────────────────────┐
                    │ YES                │                NO  │
                    ▼                    ▼                    ▼
            ┌───────────────┐    ┌───────────────┐    ┌──────────────┐
            │ CONFIRMED     │    │ ROLLBACK      │    │ REJECTED     │
            └───────┬───────┘    └───────┬───────┘    └──────┬───────┘
                    │                    │                    │
            Publish to orders      Compensate           No delivery


Step 4: DELIVERY CREATION (only for CONFIRMED orders)
─────────────────────────────────────────
Order Service ──► Publish CONFIRMED order to "orders" topic

                                         │
                                         ▼
                                ┌────────────────┐
                                │ Delivery Svc   │
                                │ Kafka Listener │
                                └────────┬───────┘
                                         │
                                ┌────────▼────────┐
                                │ Status =        │
                                │ CONFIRMED?      │
                                └────────┬────────┘
                                         │
                                    ┌────┴────┐
                                YES │         │ NO - skip
                                    ▼         │
                            ┌────────────┐    │
                            │ Create     │    │
                            │ Delivery   │    │
                            │ ($9.99)    │    │
                            └────────┬───┘    │
                                     │        │
                            ┌────────▼────────▼───┐
                            │ Save to database    │
                            └─────────────────────┘


Step 5: PRICE CHANGE (does NOT affect existing orders!)
─────────────────────────────────────────
Client                Price Service              Existing Orders
  │                         │                          │
  │  POST /prices/1/discount│                          │
  ├────────────────────────►│                          │
  │  (20% off)              │                          │
  │                         │                          │
  │                         │ Update price             │
  │                         │ Create new version       │
  │                         │                          │
  │                         │ Publish to price-updates │
  │                         │                          │
  │  200 OK                 │                          │
  │◄────────────────────────┤                          │
  │  New price: $88         │                          │
  │                         │                          │
  │                         │   ┌──────────────────────┐
  │                         │   │ Orders STILL show    │
  │                         │   │ old price ($110)     │
  │                         │   │ from snapshot!       │
  │                         │   └──────────────────────┘
  │                         │                          │
  │                         │ Future orders use $88    │


════════════════════════════════════════════════════════════════════════════════
                          KEY ARCHITECTURAL PRINCIPLES
════════════════════════════════════════════════════════════════════════════════

1. PRICE IMMUTABILITY
   └─ Orders snapshot price at checkout time
   └─ Price changes NEVER affect existing orders
   └─ Achieved via PriceSnapshot with versioning

2. SERVICE ISOLATION
   └─ Payment Service never queries Price Service directly
   └─ Payment only reads price from Order's snapshot
   └─ Stock Service completely price-agnostic

3. EVENT-DRIVEN ARCHITECTURE
   └─ All inter-service communication via Kafka
   └─ Loose coupling between services
   └─ Saga pattern for distributed transactions

4. DOMAIN SEGREGATION
   └─ Price Service: Single source of truth for prices
   └─ Order Service: Orchestration + price snapshotting
   └─ Payment Service: Financial transactions
   └─ Stock Service: Inventory management
   └─ Delivery Service: Order fulfillment

5. BACKWARD COMPATIBILITY
   └─ Old Order.price field maintained (deprecated)
   └─ Services check totalAmount first, fallback to price
   └─ No breaking changes to existing functionality


════════════════════════════════════════════════════════════════════════════════
                            SERVICE DEPENDENCIES
════════════════════════════════════════════════════════════════════════════════

┌─────────────┐
│   Kafka     │  ◄──────────────────────── All services depend on Kafka
└─────────────┘

┌─────────────┐
│Price Service│  ◄──────────────────────── Independent (no dependencies)
└─────────────┘
      │
      │ REST API
      ▼
┌─────────────┐
│Order Service│  ◄──────────────────────── Depends on Price Service (REST)
└─────────────┘                             Depends on Kafka
      │
      │ Kafka events
      ▼
┌──────────────────────────────────┐
│Payment│Stock│Delivery Services   │  ◄─── Depend on Kafka only
└──────────────────────────────────┘       (no inter-service REST calls)


════════════════════════════════════════════════════════════════════════════════
                               DATA CONSISTENCY
════════════════════════════════════════════════════════════════════════════════

EVENTUAL CONSISTENCY via Kafka:
  - Orders processed asynchronously
  - State reconciled via stream joins
  - DLQ for failed processing

STRONG CONSISTENCY within each service:
  - H2 transactional guarantees
  - @Transactional annotations
  - Rollback on errors


════════════════════════════════════════════════════════════════════════════════
                            MONITORING & OBSERVABILITY
════════════════════════════════════════════════════════════════════════════════

Kafka Topic Monitoring:
  podman exec -it redpanda rpk topic consume <topic-name>

Service Logs:
  - Each service logs: INFO, WARN, ERROR
  - Price changes logged with version
  - Order snapshots logged with price info
  - Deliveries logged on creation

Health Checks:
  - Price Service: GET http://localhost:8093/prices
  - Order Service: GET http://localhost:8080/orders
  - Delivery Service: GET http://localhost:8094/deliveries

DLQ Monitoring:
  ./monitor-dlq.sh


════════════════════════════════════════════════════════════════════════════════
```

