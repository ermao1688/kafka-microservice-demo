#!/bin/bash

echo "==================================="
echo "  Redis Cache Performance Test"
echo "==================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Test Price Service
echo -e "${BLUE}Testing Price Service Cache (port 8093)${NC}"
echo ""

echo -e "${YELLOW}Test 1: First request for product 1 (should be cache MISS)${NC}"
time curl -s http://localhost:8093/prices/1 | python3 -m json.tool
echo ""

sleep 1

echo -e "${YELLOW}Test 2: Second request for product 1 (should be cache HIT - faster)${NC}"
time curl -s http://localhost:8093/prices/1 | python3 -m json.tool
echo ""

echo -e "${YELLOW}Test 3: Apply discount (invalidates cache)${NC}"
curl -s -X POST "http://localhost:8093/prices/1/discount?discountPercentage=0.10" | python3 -m json.tool
echo ""

sleep 1

echo -e "${YELLOW}Test 4: Request after update (cache MISS again with new price)${NC}"
time curl -s http://localhost:8093/prices/1 | python3 -m json.tool
echo ""

# Test Stock Service
echo -e "${BLUE}Testing Stock Service Cache (port 8092)${NC}"
echo ""

echo -e "${YELLOW}Test 5: Get all products (first call - cache MISS)${NC}"
time curl -s http://localhost:8092/products > /dev/null
echo ""

sleep 1

echo -e "${YELLOW}Test 6: Get all products again (should be cache HIT - faster)${NC}"
time curl -s http://localhost:8092/products > /dev/null
echo ""

# Test Delivery Service
echo -e "${BLUE}Testing Delivery Service Cache (port 8094)${NC}"
echo ""

echo -e "${YELLOW}Test 7: Get all deliveries (first call - cache MISS)${NC}"
time curl -s http://localhost:8094/deliveries > /dev/null
echo ""

sleep 1

echo -e "${YELLOW}Test 8: Get all deliveries again (should be cache HIT - faster)${NC}"
time curl -s http://localhost:8094/deliveries > /dev/null
echo ""

# Cache Stats
echo ""
echo -e "${GREEN}=== Cache Statistics ===${NC}"
echo ""

echo -e "${BLUE}Price Service Cache Stats:${NC}"
curl -s http://localhost:8093/cache/stats | python3 -m json.tool
echo ""

echo -e "${BLUE}Stock Service Cache Stats:${NC}"
curl -s http://localhost:8092/cache/stats | python3 -m json.tool
echo ""

echo -e "${BLUE}Delivery Service Cache Stats:${NC}"
curl -s http://localhost:8094/cache/stats | python3 -m json.tool
echo ""

# Redis Keys
echo -e "${GREEN}=== Redis Keys (direct from Redis) ===${NC}"
if command -v podman &> /dev/null; then
    echo "Using podman..."
    podman exec redis redis-cli KEYS "*price*"
    podman exec redis redis-cli KEYS "*stock*"
    podman exec redis redis-cli KEYS "*delivery*"
elif command -v docker &> /dev/null; then
    echo "Using docker..."
    docker exec redis redis-cli KEYS "*price*"
    docker exec redis redis-cli KEYS "*stock*"
    docker exec redis redis-cli KEYS "*delivery*"
else
    echo "Neither podman nor docker found. Skipping Redis direct access."
fi

echo ""
echo -e "${GREEN}=== Test Complete! ===${NC}"
echo ""
echo "To clear all caches:"
echo "  curl -X DELETE http://localhost:8093/cache/clear"
echo "  curl -X DELETE http://localhost:8092/cache/clear"
echo "  curl -X DELETE http://localhost:8094/cache/clear"

