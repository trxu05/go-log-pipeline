#!/bin/bash

# Test script for the log ingestion service

INGESTION_URL="http://localhost:8080/api/v1"

echo "Testing Log Ingestion Service"
echo "=============================="
echo ""

# Test health endpoint
echo "1. Testing health endpoint..."
curl -s "$INGESTION_URL/health" | jq .
echo ""
echo ""

# Test batch log submission
echo "2. Testing batch log submission..."
curl -s -X POST "$INGESTION_URL/logs" \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "level": "INFO",
        "message": "Application started successfully",
        "source": "api-server",
        "metadata": {
          "version": "1.0.0",
          "environment": "production"
        }
      },
      {
        "level": "WARN",
        "message": "High memory usage detected",
        "source": "monitoring",
        "metadata": {
          "memory_usage": "85%",
          "threshold": "80%"
        }
      },
      {
        "level": "ERROR",
        "message": "Database connection timeout",
        "source": "db-client",
        "metadata": {
          "error_code": "DB_TIMEOUT",
          "retry_count": 3
        }
      }
    ]
  }' | jq .
echo ""
echo ""

# Test with larger batch
echo "3. Testing larger batch (10 logs)..."
logs_json=$(jq -n '[range(10) | {
  "level": (["INFO", "WARN", "ERROR", "DEBUG"] | .[. % 4]),
  "message": "Test log message \(.)",
  "source": "test-service",
  "metadata": {"index": ., "timestamp": now}
}] | {logs: .}')

curl -s -X POST "$INGESTION_URL/logs" \
  -H "Content-Type: application/json" \
  -d "$logs_json" | jq .
echo ""
echo ""

# Test validation (should fail)
echo "4. Testing validation (empty logs array - should fail)..."
curl -s -X POST "$INGESTION_URL/logs" \
  -H "Content-Type: application/json" \
  -d '{"logs": []}' | jq .
echo ""
echo ""

# Test validation (missing required fields - should fail)
echo "5. Testing validation (missing level - should fail)..."
curl -s -X POST "$INGESTION_URL/logs" \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "message": "Missing level field"
      }
    ]
  }' | jq .
echo ""
echo ""

echo "Tests completed!"

