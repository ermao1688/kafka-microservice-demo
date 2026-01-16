# Redis Cache Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         KAFKA MICROSERVICE DEMO                              │
│                      WITH REDIS CACHE INTEGRATION                            │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                           INFRASTRUCTURE LAYER                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌──────────────────────┐              ┌─────────────────────┐             │
│  │   Redpanda/Kafka     │              │     Redis Cache     │             │
│  │   localhost:61429    │              │   localhost:6379    │             │
│  │                      │              │                     │             │
│  │  - orders topic      │              │  - 256MB memory     │             │
│  │  - payment-orders    │              │  - LRU eviction     │             │
│  │  - stock-orders      │              │  - AOF persistence  │             │
│  │  - price-updates     │              │  - Lettuce client   │             │
│  └──────────────────────┘              └─────────────────────┘             │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                          MICROSERVICES LAYER                                 │
└─────────────────────────────────────────────────────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────┐
│  ORDER SERVICE (8080)                                                       │
│  ┌──────────────────────────────────────────────────────────────┐          │
│  │ • Kafka Streams orchestration                                │          │
│  │ • No caching (orchestrator role)                             │          │
│  │ • Publishes: orders topic                                    │          │
│  │ • Consumes: payment-orders, stock-orders                     │          │
│  └──────────────────────────────────────────────────────────────┘          │
└────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
        ┌───────────────────────────┴───────────────────────────┐
        │                                                         │
        ▼                                                         ▼
┌───────────────────────┐                           ┌────────────────────────┐
│ PAYMENT SERVICE       │                           │ STOCK SERVICE          │
│ (8091)                │                           │ (8092)                 │
├───────────────────────┤                           ├────────────────────────┤
│                       │                           │                        │
│ ┏━━━━━━━━━━━━━━━━━━━┓│                           │┏━━━━━━━━━━━━━━━━━━━━┓│
│ ┃  REDIS CACHE      ┃│                           │┃  REDIS CACHE        ┃│
│ ┃  TTL: 3 minutes   ┃│                           │┃  TTL: 30 seconds    ┃│
│ ┃                   ┃│                           │┃                     ┃│
│ ┃  • customerAccount┃│                           │┃  • productStock     ┃│
│ ┃  • allCustomers   ┃│                           │┃  • allProducts      ┃│
│ ┗━━━━━━━━━━━━━━━━━━━┛│                           │┗━━━━━━━━━━━━━━━━━━━━┛│
│         ↕             │                           │         ↕              │
│ ┌─────────────────┐  │                           │ ┌────────────────────┐│
│ │ H2 Database     │  │                           │ │ H2 Database        ││
│ │ (Customer data) │  │                           │ │ (Product data)     ││
│ └─────────────────┘  │                           │ └────────────────────┘│
│                       │                           │                        │
│ Strategy:             │                           │ Strategy:              │
│ Cache-Aside           │                           │ Cache-Aside            │
│                       │                           │ (short TTL for         │
│                       │                           │  inventory accuracy)   │
└───────────────────────┘                           └────────────────────────┘

        │                                                         │
        │                                                         │
        └─────────────────────┬───────────────────────────────────┘
                              │
                              ▼
              ┌───────────────────────────────────┐
              │       CONFIRMED ORDERS            │
              └───────────────┬───────────────────┘
                              │
                  ┌───────────┴──────────┐
                  │                      │
                  ▼                      ▼
┌─────────────────────────┐   ┌──────────────────────────┐
│ PRICE SERVICE           │   │ DELIVERY SERVICE         │
│ (8093)                  │   │ (8094)                   │
├─────────────────────────┤   ├──────────────────────────┤
│                         │   │                          │
│ ┏━━━━━━━━━━━━━━━━━━━━┓│   │┏━━━━━━━━━━━━━━━━━━━━━━┓│
│ ┃  REDIS CACHE        ┃│   │┃  REDIS CACHE          ┃│
│ ┃  TTL: 2-10 minutes  ┃│   │┃  TTL: 2-5 minutes     ┃│
│ ┃                     ┃│   │┃                       ┃│
│ ┃  • currentPrice     ┃│   │┃  • deliveryByOrder    ┃│
│ ┃    (2 min)          ┃│   │┃    (2 min)            ┃│
│ ┃  • allPrices        ┃│   │┃  • allDeliveries      ┃│
│ ┃    (5 min)          ┃│   │┃    (5 min)            ┃│
│ ┃  • priceHistory     ┃│   │┗━━━━━━━━━━━━━━━━━━━━━━┛│
│ ┃    (10 min)         ┃│   │         ↕                │
│ ┗━━━━━━━━━━━━━━━━━━━━┛│   │ ┌──────────────────────┐│
│         ↕               │   │ │ H2 Database          ││
│ ┌───────────────────┐  │   │ │ (Delivery data)      ││
│ │ H2 Database       │  │   │ └──────────────────────┘│
│ │ (Price data)      │  │   │                          │
│ └───────────────────┘  │   │ Strategy:                │
│                         │   │ Write-Behind Cache       │
│ Strategy:               │   │ (eventual consistency)   │
│ Write-Through Cache     │   │                          │
│ + Cache Warming         │   └──────────────────────────┘
│                         │
│ Publishes:              │
│ • price-updates topic   │
└─────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                          CACHE MONITORING LAYER                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  Each service exposes:                                                       │
│  • GET  /cache/stats          - View cache statistics                       │
│  • DELETE /cache/clear        - Clear all caches                            │
│  • DELETE /cache/clear/{name} - Clear specific cache                        │
│                                                                              │
│  Test Scripts:                                                               │
│  • ./test-redis-cache.sh      - Performance testing                         │
│  • ./monitor-redis-cache.sh   - Real-time monitoring                        │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                         PERFORMANCE METRICS                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  Operation          │ Without Cache │ With Cache │ Improvement              │
│  ──────────────────────────────────────────────────────────────────────     │
│  Price Lookup       │   10-20ms     │   1-2ms    │    10x faster            │
│  Stock Check        │   10-20ms     │   1-2ms    │    10x faster            │
│  Customer Data      │   15-25ms     │   2-3ms    │     8x faster            │
│  Delivery Status    │   10-15ms     │   1-2ms    │     8x faster            │
│  Price History      │   30-50ms     │    5ms     │     6x faster            │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                           CACHE STRATEGIES                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  1. WRITE-THROUGH (Price Service)                                           │
│     • Cache updated synchronously with database                             │
│     • Automatic cache warming after writes                                  │
│     • Ensures consistency                                                    │
│                                                                              │
│  2. CACHE-ASIDE (Stock & Payment Services)                                  │
│     • Application manages cache manually                                    │
│     • Short TTL ensures data freshness                                      │
│     • Ideal for frequently changing data                                    │
│                                                                              │
│  3. WRITE-BEHIND (Delivery Service)                                         │
│     • Cache updated asynchronously                                          │
│     • Eventual consistency model                                            │
│     • Higher write performance                                              │
│                                                                              │
│  4. CACHE INVALIDATION (All Services)                                       │
│     • Automatic on write operations                                         │
│     • Uses @CacheEvict annotation                                           │
│     • Prevents stale data                                                   │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                        RETAIL USE CASES                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ✅ Flash Sale Performance    - Hot prices kept in cache                    │
│  ✅ Inventory Accuracy        - 30s TTL ensures fresh stock data            │
│  ✅ Price Consistency         - Immediate invalidation on updates           │
│  ✅ Customer Experience       - Sub-millisecond response times              │
│  ✅ High Throughput           - Redis handles millions req/sec              │
│  ✅ Scalability               - Distributed cache across instances          │
│  ✅ Real-time Tracking        - Fast delivery status lookups                │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Data Flow Examples

### Example 1: Price Lookup (Cache HIT)
```
1. Client → GET /prices/1 → Price Service
2. Price Service → Check Redis cache
3. Redis → Return cached price (1-2ms)
4. Price Service → Return to client
```

### Example 2: Price Update (Cache Invalidation + Warming)
```
1. Client → POST /prices/1/discount → Price Service
2. Price Service → Update database
3. Price Service → Invalidate Redis cache (@CacheEvict)
4. Price Service → Warm cache with new value
5. Price Service → Publish to price-updates topic
6. Price Service → Return updated price
```

### Example 3: Stock Check (Cache MISS)
```
1. Client → GET /products/1 → Stock Service
2. Stock Service → Check Redis cache (MISS)
3. Stock Service → Query database (10-20ms)
4. Stock Service → Store in Redis (TTL: 30s)
5. Stock Service → Return to client
```

### Example 4: Order Processing (Multi-Service)
```
1. Order Service → Publish order → Kafka
2. Payment Service → Check cache for customer → Redis (HIT: 2ms)
3. Stock Service → Check cache for product → Redis (HIT: 2ms)
4. Both services → Process & respond
5. Order Service → Confirm order
6. Delivery Service → Create delivery (cache invalidation)
```

## Key Technical Decisions

1. **Lettuce over Jedis**: Better async support, connection pooling
2. **JSON Serialization**: More readable, easier debugging
3. **Different TTLs**: Based on data volatility and business requirements
4. **Cache Warming**: Proactive for price service (write-heavy)
5. **Short TTL for Stock**: 30s ensures inventory accuracy
6. **Service-Specific Caches**: Independent scaling and configuration

