#!/bin/bash

echo "==================================="
echo "  Redis Cache Monitoring"
echo "==================================="
echo ""

# Check if service is provided as argument
SERVICE=${1:-"all"}

monitor_service() {
    local service_name=$1
    local port=$2
    
    echo "==================================="
    echo "  $service_name Cache Monitoring"
    echo "==================================="
    echo ""
    
    echo "Cache Statistics:"
    curl -s http://localhost:$port/cache/stats | python3 -m json.tool
    echo ""
    
    echo "-----------------------------------"
    echo ""
}

case $SERVICE in
    "price")
        monitor_service "Price Service" 8093
        ;;
    "stock")
        monitor_service "Stock Service" 8092
        ;;
    "delivery")
        monitor_service "Delivery Service" 8094
        ;;
    "all"|*)
        monitor_service "Price Service" 8093
        monitor_service "Stock Service" 8092
        monitor_service "Delivery Service" 8094
        
        echo "==================================="
        echo "  Redis Server Info"
        echo "==================================="
        echo ""
        
        if command -v podman &> /dev/null; then
            echo "Using podman..."
            echo "Redis Keys Count:"
            podman exec redis redis-cli DBSIZE
            echo ""
            echo "Redis Memory Usage:"
            podman exec redis redis-cli INFO memory | grep "used_memory_human"
            echo ""
            echo "All Cache Keys:"
            podman exec redis redis-cli KEYS "*"
        elif command -v docker &> /dev/null; then
            echo "Using docker..."
            echo "Redis Keys Count:"
            docker exec redis redis-cli DBSIZE
            echo ""
            echo "Redis Memory Usage:"
            docker exec redis redis-cli INFO memory | grep "used_memory_human"
            echo ""
            echo "All Cache Keys:"
            docker exec redis redis-cli KEYS "*"
        else
            echo "Neither podman nor docker found."
        fi
        ;;
esac

echo ""
echo "Usage: $0 [price|stock|delivery|all]"
echo ""
echo "To clear specific cache:"
echo "  curl -X DELETE http://localhost:8093/cache/clear/currentPrice"
echo ""
echo "To clear all caches for a service:"
echo "  curl -X DELETE http://localhost:8093/cache/clear"

