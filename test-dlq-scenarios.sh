#!/bin/bash

# Script to test various DLQ scenarios

KAFKA_BROKER="localhost:61429"
ORDER_SERVICE="http://localhost:8080"

echo "==================================="
echo "DLQ Testing Scenarios"
echo "==================================="
echo ""
echo "Select test scenario:"
echo "1) Create valid order (should succeed)"
echo "2) Create order with invalid customer (payment failure)"
echo "3) Create order with invalid product (stock failure)"
echo "4) Create order with both failures"
echo "5) Create orphaned payment order (no stock match)"
echo "6) Stress test - multiple orders"
echo ""
read -p "Enter choice [1-6]: " choice

case $choice in
    1)
        echo ""
        echo "Creating valid order..."
        curl -X POST "$ORDER_SERVICE/orders" \
            -H "Content-Type: application/json" \
            -d '{
                "customerId": 1,
                "productId": 1,
                "productCount": 5,
                "price": 100,
                "status": "NEW"
            }'
        ;;
    2)
        echo ""
        echo "Creating order with invalid customer ID (999999)..."
        curl -X POST "$ORDER_SERVICE/orders" \
            -H "Content-Type: application/json" \
            -d '{
                "customerId": 999999,
                "productId": 1,
                "productCount": 5,
                "price": 100,
                "status": "NEW"
            }'
        ;;
    3)
        echo ""
        echo "Creating order with invalid product ID (999999)..."
        curl -X POST "$ORDER_SERVICE/orders" \
            -H "Content-Type: application/json" \
            -d '{
                "customerId": 1,
                "productId": 999999,
                "productCount": 5,
                "price": 100,
                "status": "NEW"
            }'
        ;;
    4)
        echo ""
        echo "Creating order with both invalid customer and product..."
        curl -X POST "$ORDER_SERVICE/orders" \
            -H "Content-Type: application/json" \
            -d '{
                "customerId": 999999,
                "productId": 999999,
                "productCount": 5,
                "price": 100,
                "status": "NEW"
            }'
        ;;
    5)
        echo ""
        echo "Producing orphaned payment order (will timeout in join)..."
        echo '{"id":999,"customerId":1,"productId":1,"productCount":5,"price":100,"status":"ACCEPT","source":"payment"}' | \
        podman exec -i redpanda rpk topic produce payment-orders \
            --brokers "$KAFKA_BROKER" \
            --key "999" \
            --partition 0
        echo ""
        echo "⏳ Wait 15 seconds for join timeout, then check orders.join.DLQ"
        ;;
    6)
        echo ""
        echo "Creating 10 orders rapidly..."
        for i in {1..10}; do
            # Mix of valid and invalid orders
            CUSTOMER_ID=$((1 + RANDOM % 25))
            PRODUCT_ID=$((1 + RANDOM % 120))
            
            curl -X POST "$ORDER_SERVICE/orders" \
                -H "Content-Type: application/json" \
                -d "{
                    \"customerId\": $CUSTOMER_ID,
                    \"productId\": $PRODUCT_ID,
                    \"productCount\": 5,
                    \"price\": 100,
                    \"status\": \"NEW\"
                }" &
            
            sleep 0.2
        done
        wait
        ;;
    *)
        echo "Invalid choice"
        exit 1
        ;;
esac

echo ""
echo ""
echo "✅ Test scenario executed!"
echo ""
echo "Next steps:"
echo "1. Check service logs for errors"
echo "2. Run ./monitor-dlq.sh to see DLQ messages"
echo "3. Check DLQ message counts: ./check-dlq-stats.sh"

