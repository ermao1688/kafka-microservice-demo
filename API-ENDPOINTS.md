# API Endpoints Reference

## Order Service (Port 8080)

### Orders

**Create Order**
```bash
POST http://localhost:8080/orders
Content-Type: application/json

{
  "customerId": 1,
  "productId": 5,
  "productCount": 3,
  "price": 300,
  "status": "NEW"
}
```

**Get All Orders**
```bash
GET http://localhost:8080/orders
```

**Generate 100 Test Orders**
```bash
POST http://localhost:8080/orders/generate
```

### Customers (Proxy to Payment Service)

**Get All Customers**
```bash
GET http://localhost:8080/orders/customers
```
Returns all customer accounts with their available and reserved balances.

**Get Customer by ID**
```bash
GET http://localhost:8080/orders/customers/{id}
```
Example:
```bash
GET http://localhost:8080/orders/customers/1
```
Returns a specific customer by ID.

### Products (Proxy to Stock Service)

**Get All Products**
```bash
GET http://localhost:8080/orders/products
```
Returns all products with their available and reserved inventory.

**Get Product by ID**
```bash
GET http://localhost:8080/orders/products/{id}
```
Example:
```bash
GET http://localhost:8080/orders/products/1
```
Returns a specific product by ID.

---

## Payment Service (Port 8091)

**Get All Customers**
```bash
GET http://localhost:8091/customers
```

Response example:
```json
[
  {
    "id": 1,
    "name": "John Doe",
    "amountAvailable": 5000,
    "amountReserved": 0
  }
]
```

**Get Customer by ID**
```bash
GET http://localhost:8091/customers/{id}
```

Example:
```bash
GET http://localhost:8091/customers/1
```

Response example:
```json
{
  "id": 1,
  "name": "John Doe",
  "amountAvailable": 5000,
  "amountReserved": 0
}
```

---

## Stock Service (Port 8092)

**Get All Products**
```bash
GET http://localhost:8092/products
```

Response example:
```json
[
  {
    "id": 1,
    "name": "Product0",
    "availableItems": 500,
    "reservedItems": 0
  }
]
```

**Get Product by ID**
```bash
GET http://localhost:8092/products/{id}
```

Example:
```bash
GET http://localhost:8092/products/1
```

Response example:
```json
{
  "id": 1,
  "name": "Product0",
  "availableItems": 500,
  "reservedItems": 0
}
```

---

## Test Commands

### Test the new endpoints from order-service:

```bash
# Get all customers via order-service
curl http://localhost:8080/orders/customers

# Get customer by ID via order-service
curl http://localhost:8080/orders/customers/1

# Get all products via order-service
curl http://localhost:8080/orders/products

# Get product by ID via order-service
curl http://localhost:8080/orders/products/1

# Get all orders
curl http://localhost:8080/orders
```

### Direct access to services:

```bash
# Direct customer access
curl http://localhost:8091/customers
curl http://localhost:8091/customers/1

# Direct product access
curl http://localhost:8092/products
curl http://localhost:8092/products/1
```

### Create test order with specific customer and product:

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

---

## Architecture

```
┌─────────────────────────────────────────┐
│         Order Service (8080)            │
│  ┌───────────────────────────────────┐  │
│  │  GET /orders/customers  ────────┐ │  │
│  │  GET /orders/products   ────────┼─┼──┼─► Proxies to other services
│  │  GET /orders                    │ │  │
│  │  POST /orders                   │ │  │
│  │  POST /orders/generate          │ │  │
│  └───────────────────────────────────┘  │
└─────────────────────────────────────────┘
              │                   │
              ▼                   ▼
┌────────────────────┐  ┌────────────────────┐
│ Payment (8091)     │  │ Stock (8092)       │
│ GET /customers     │  │ GET /products      │
└────────────────────┘  └────────────────────┘
```

The order-service acts as an API gateway, providing convenient access to customer and product data from the other microservices.

