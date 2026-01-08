#!/bin/bash

# Usage: ./start-payment-instance.sh [port]
# Example: ./start-payment-instance.sh 8093

PORT=${1:-8091}

echo "Starting payment-service on port $PORT..."

cd payment-service
mvn spring-boot:run -Dspring-boot.run.arguments="--server.port=$PORT"

