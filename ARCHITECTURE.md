# Architecture Overview

## System Design

This distributed log processing system demonstrates a scalable, high-throughput architecture for ingesting, processing, and storing log data.

### Key Design Decisions

1. **Asynchronous Processing**: Logs are accepted via HTTP API and processed asynchronously through a worker pool, preventing request blocking.

2. **Message Queue Pattern**: Kafka serves as a buffer between ingestion and processing, enabling:
   - Decoupling of services
   - Backpressure handling
   - Horizontal scaling
   - Fault tolerance

3. **Partition-Based Parallelism**: Kafka topics are partitioned, allowing multiple consumers to process messages in parallel.

4. **Time-Partitioned Storage**: PostgreSQL tables are partitioned by timestamp, optimizing:
   - Query performance (partition pruning)
   - Maintenance operations (old partition deletion)
   - Index efficiency

## Data Flow

```
Client Request
    ↓
[Gin HTTP Server]
    ↓
[Request Validation]
    ↓
[Worker Pool Queue]
    ↓
[Worker Goroutines]
    ↓
[Kafka Producer] → [Kafka Topic (Partitioned)]
    ↓
[Kafka Consumers (Per Partition)]
    ↓
[PostgreSQL Writer]
    ↓
[Time-Partitioned Table]
```

## Components

### Ingestion Service

- **Framework**: Gin (lightweight, high-performance HTTP framework)
- **Worker Pool**: Configurable goroutine pool for async processing
- **Validation**: Input validation with detailed error messages
- **Batching**: Supports up to 1000 logs per batch request

### Kafka Pipeline

- **Partitions**: 3 partitions by default (configurable)
- **Producer**: Batched writes with configurable batch size and timeout
- **Consumer**: Explicit partition consumption for guaranteed parallelism
- **Balancing**: LeastBytes balancer for even distribution

### Processor Service

- **Parallelism**: One consumer goroutine per partition
- **Error Handling**: Continues processing on individual message failures
- **Backpressure**: Handles Kafka backpressure gracefully

### PostgreSQL Storage

- **Partitioning**: Monthly partitions by timestamp
- **Indexes**: 
  - Primary key on `id`
  - B-tree indexes on `timestamp`, `level`, `source`
  - GIN index on `metadata` (JSONB)
- **Analytics**: Pre-built views for common queries

## Scalability Considerations

1. **Horizontal Scaling**: 
   - Multiple ingestion service instances can share the same Kafka topic
   - Multiple processor instances can consume from the same consumer group
   - Kafka partitions enable true parallelism

2. **Vertical Scaling**:
   - Worker pool size is configurable
   - Connection pool sizes are tuned for throughput

3. **Storage Scaling**:
   - Time partitioning allows easy archival of old data
   - Partition pruning improves query performance
   - Indexes are partition-local, reducing maintenance overhead

## Performance Optimizations

1. **Batch Processing**: Kafka producer batches messages for better throughput
2. **Connection Pooling**: PostgreSQL connection pool reduces connection overhead
3. **Async Writes**: Worker pool prevents blocking on Kafka writes
4. **Partition Pruning**: Queries automatically skip irrelevant partitions
5. **JSONB Indexing**: GIN index on metadata enables fast JSON queries

## Fault Tolerance

1. **Kafka**: Messages are persisted and replicated
2. **Consumer Groups**: Automatic rebalancing on consumer failures
3. **Error Handling**: Individual message failures don't stop processing
4. **Idempotency**: Log IDs prevent duplicate inserts
5. **Health Checks**: Docker health checks ensure service availability

## Monitoring & Observability

- Structured JSON logging with logrus
- Request/response logging
- Error tracking with context
- Partition-level metrics in logs

## Future Enhancements

- Metrics collection (Prometheus)
- Distributed tracing (OpenTelemetry)
- Dead letter queue for failed messages
- Automatic partition creation scheduling
- Query API for log retrieval
- Rate limiting on ingestion endpoint

