#!/bin/bash

# Script to query logs from PostgreSQL

POSTGRES_HOST="${POSTGRES_HOST:-localhost}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_USER="${POSTGRES_USER:-postgres}"
POSTGRES_DB="${POSTGRES_DB:-logdb}"

echo "Querying logs from PostgreSQL"
echo "=============================="
echo ""

# Query recent logs
echo "1. Recent logs (last 10):"
psql -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
SELECT id, timestamp, level, message, source 
FROM logs 
ORDER BY timestamp DESC 
LIMIT 10;
"
echo ""

# Query logs by level
echo "2. Logs grouped by level (last 24 hours):"
psql -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
SELECT level, COUNT(*) as count 
FROM logs 
WHERE timestamp >= NOW() - INTERVAL '24 hours'
GROUP BY level 
ORDER BY count DESC;
"
echo ""

# Query analytics view
echo "3. Analytics view (hourly breakdown):"
psql -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
SELECT * FROM logs_analytics 
ORDER BY hour DESC 
LIMIT 10;
"
echo ""

# Query by source
echo "4. Logs by source (last 24 hours):"
psql -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
SELECT source, COUNT(*) as count 
FROM logs 
WHERE timestamp >= NOW() - INTERVAL '24 hours'
  AND source IS NOT NULL
GROUP BY source 
ORDER BY count DESC;
"
echo ""

echo "Queries completed!"

