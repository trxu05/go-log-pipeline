# Distributed Log Processing System

A high-throughput, distributed log processing system built with Go, Gin, Kafka, and PostgreSQL. This system demonstrates scalable log ingestion, asynchronous processing, and time-partitioned data storage for efficient analytical queries.

## Architecture

```
┌─────────────┐      ┌──────────────┐      ┌─────────────┐      ┌──────────────┐
│   Clients   │─────▶│   Ingestion  │─────▶│    Kafka    │─────▶│  Processor   │
│             │      │   Service    │      │  (Partition)│      │  (Consumer)  │
└─────────────┘      └──────────────┘      └─────────────┘      └──────┬───────┘
                                                                        │
                                                                        ▼
                                                                 ┌──────────────┐
                                                                 │  PostgreSQL  │
                                                                 │ (Partitioned)│
                                                                 └──────────────┘
```

### Components

1. **Ingestion Service** (`cmd/ingestion`)
   - REST API built with Gin framework
   - Batch log submission endpoint
   - Input validation
   - Asynchronous processing via goroutine worker pool
   - Publishes logs to Kafka

2. **Kafka Pipeline**
   - Topic with multiple partitions for parallel processing
   - Consumer groups for distributed consumption
   - High-throughput message queuing

3. **Processor Service** (`cmd/processor`)
   - Kafka consumer with partition-based parallelism
   - Writes logs to PostgreSQL
   - Handles multiple partitions concurrently

4. **PostgreSQL Storage**
   - Time-partitioned tables (monthly partitions)
   - Optimized indexes for analytical queries
   - Automatic partition management

## Features

- ✅ **High-Throughput Ingestion**: Batch API with async processing
- ✅ **Scalable Processing**: Worker pool pattern with configurable size
- ✅ **Distributed Architecture**: Kafka-based message queue with partitions
- ✅ **Parallel Consumption**: Consumer groups processing multiple partitions
- ✅ **Time-Partitioned Storage**: PostgreSQL tables partitioned by timestamp
- ✅ **Production Ready**: Docker Compose deployment with health checks
- ✅ **Input Validation**: Comprehensive request validation
- ✅ **Error Handling**: Robust error handling and logging

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Go 1.21+ (for local development)

### Using Docker Compose (Recommended)

1. Clone the repository:
```bash
git clone https://github.com/trxu05/go-log-pipeline.git
cd go-log-pipeline
```

2. Start all services:
```bash
docker-compose up -d
```

This will start:
- Zookeeper (port 2181)
- Kafka (port 9092)
- PostgreSQL (port 5432)
- Ingestion Service (port 8080)
- Processor Service

3. Wait for services to be healthy (about 30 seconds)

4. Test the ingestion service:
```bash
curl -X POST http://localhost:8080/api/v1/logs \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "level": "INFO",
        "message": "Application started",
        "source": "api-server",
        "metadata": {"user_id": "123", "request_id": "abc"}
      },
      {
        "level": "ERROR",
        "message": "Database connection failed",
        "source": "db-client",
        "metadata": {"error_code": "DB_CONN_ERR"}
      }
    ]
  }'
```

5. Check health:
```bash
curl http://localhost:8080/api/v1/health
```

### Local Development

1. Start infrastructure services:
```bash
docker-compose up -d zookeeper kafka postgres
```

2. Run database migrations:
```bash
psql -h localhost -U postgres -d logdb -f migrations/001_init_schema.sql
```

3. Set environment variables:
```bash
export KAFKA_BROKERS=localhost:9092
export KAFKA_TOPIC=log-events
export POSTGRES_DSN=postgres://postgres:postgres@localhost:5432/logdb?sslmode=disable
```

4. Run ingestion service:
```bash
go run cmd/ingestion/main.go
```

5. Run processor service (in another terminal):
```bash
go run cmd/processor/main.go
```

## API Documentation

### POST /api/v1/logs

Submit a batch of log entries for processing.

**Request Body:**
```json
{
  "logs": [
    {
      "id": "optional-uuid",
      "timestamp": "2024-01-15T10:30:00Z",
      "level": "INFO|WARN|ERROR|DEBUG",
      "message": "Log message",
      "source": "service-name",
      "metadata": {
        "key": "value"
      }
    }
  ]
}
```

**Response:**
```json
{
  "message": "Logs accepted for processing",
  "count": 2
}
```

**Constraints:**
- Maximum 1000 logs per batch
- `level` and `message` are required
- `timestamp` defaults to current time if not provided
- `id` is auto-generated if not provided

### GET /api/v1/health

Health check endpoint.

**Response:**
```json
{
  "status": "healthy"
}
```

## Configuration

Environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | 8080 | Ingestion service port |
| `ENVIRONMENT` | development | Environment mode |
| `KAFKA_BROKERS` | localhost:9092 | Kafka broker addresses (comma-separated) |
| `KAFKA_TOPIC` | log-events | Kafka topic name |
| `KAFKA_CONSUMER_GROUP` | log-processor-group | Consumer group ID |
| `KAFKA_PARTITIONS` | 3 | Number of Kafka partitions |
| `POSTGRES_DSN` | postgres://... | PostgreSQL connection string |
| `WORKER_POOL_SIZE` | 10 | Number of worker goroutines |

## Database Schema

The system uses time-partitioned tables for efficient storage and querying:

- **Main Table**: `logs` (partitioned by `timestamp`)
- **Partitions**: Monthly partitions (e.g., `logs_2024_01`)
- **Indexes**: 
  - Primary key on `id`
  - Index on `timestamp`
  - Index on `level`
  - Index on `source`
  - GIN index on `metadata` (JSONB)

### Analytical Queries

Query logs by time range:
```sql
SELECT * FROM logs 
WHERE timestamp >= NOW() - INTERVAL '24 hours'
ORDER BY timestamp DESC;
```

Query by level:
```sql
SELECT level, COUNT(*) as count 
FROM logs 
WHERE timestamp >= NOW() - INTERVAL '1 day'
GROUP BY level;
```

Use the analytics view:
```sql
SELECT * FROM logs_analytics;
```

## Performance Characteristics

- **Ingestion**: Handles 1000+ logs per batch with async processing
- **Throughput**: Worker pool processes logs concurrently
- **Scalability**: Kafka partitions enable horizontal scaling
- **Storage**: Time-partitioned tables optimize query performance
- **Parallelism**: Multiple consumers process partitions simultaneously

## Project Structure

```
go-log-pipeline/
├── cmd/
│   ├── ingestion/      # Ingestion service entry point
│   └── processor/       # Processor service entry point
├── internal/
│   ├── config/         # Configuration management
│   ├── handlers/       # HTTP handlers
│   ├── kafka/          # Kafka producer/consumer
│   ├── models/         # Data models
│   ├── postgres/       # PostgreSQL connection
│   └── worker/         # Worker pool implementation
├── migrations/         # Database migrations
├── docker-compose.yml  # Full stack deployment
├── Dockerfile.ingestion
├── Dockerfile.processor
└── README.md
```

## Technologies

- **Go 1.21**: Core language
- **Gin**: HTTP web framework
- **Kafka (segmentio/kafka-go)**: Message queue
- **PostgreSQL 15**: Time-partitioned database
- **Docker Compose**: Container orchestration

## License

MIT License

