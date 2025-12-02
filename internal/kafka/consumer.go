package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
	"github.com/trxu05/go-log-pipeline/internal/models"
)

// Consumer handles consuming log entries from Kafka
type Consumer struct {
	reader      *kafka.Reader
	topic       string
	partition   int
	consumerGroup string
}

// NewConsumer creates a new Kafka consumer
// When using consumer groups, Kafka automatically assigns partitions
// For explicit partition consumption, set partition >= 0 and don't use GroupID
func NewConsumer(brokers []string, topic string, consumerGroup string, partition int) (*Consumer, error) {
	config := kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
		MaxWait:  1 * time.Second,
	}

	// Use consumer group if provided, otherwise use explicit partition
	if consumerGroup != "" && partition < 0 {
		config.GroupID = consumerGroup
		logrus.WithFields(logrus.Fields{
			"brokers":        brokers,
			"topic":          topic,
			"consumer_group": consumerGroup,
		}).Info("Kafka consumer initialized with consumer group")
	} else if partition >= 0 {
		config.Partition = partition
		logrus.WithFields(logrus.Fields{
			"brokers":   brokers,
			"topic":     topic,
			"partition": partition,
		}).Info("Kafka consumer initialized for explicit partition")
	} else {
		return nil, fmt.Errorf("either consumer group or partition must be specified")
	}

	reader := kafka.NewReader(config)

	return &Consumer{
		reader:        reader,
		topic:          topic,
		partition:     partition,
		consumerGroup: consumerGroup,
	}, nil
}

// Consume consumes messages from Kafka and writes them to PostgreSQL
func (c *Consumer) Consume(ctx context.Context, db *pgxpool.Pool) error {
	logrus.WithField("partition", c.partition).Info("Starting to consume messages")

	for {
		select {
		case <-ctx.Done():
			logrus.WithField("partition", c.partition).Info("Stopping consumer (context cancelled)")
			return nil

		default:
			// Read message from Kafka
			msg, err := c.reader.ReadMessage(ctx)
			if err != nil {
				if err == context.Canceled {
					return nil
				}
				logrus.WithError(err).WithField("partition", c.partition).Error("Failed to read message")
				time.Sleep(1 * time.Second) // Back off on error
				continue
			}

			// Deserialize log entry
			var logEntry models.LogEntry
			if err := json.Unmarshal(msg.Value, &logEntry); err != nil {
				logrus.WithError(err).WithField("partition", c.partition).Error("Failed to unmarshal log entry")
				continue
			}

			// Write to PostgreSQL
			if err := c.writeToPostgres(ctx, db, logEntry); err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{
					"partition": c.partition,
					"log_id":    logEntry.ID,
				}).Error("Failed to write log entry to PostgreSQL")
				continue
			}

			logrus.WithFields(logrus.Fields{
				"partition": c.partition,
				"log_id":    logEntry.ID,
			}).Debug("Log entry processed successfully")
		}
	}
}

// writeToPostgres writes a log entry to PostgreSQL
func (c *Consumer) writeToPostgres(ctx context.Context, db *pgxpool.Pool, logEntry models.LogEntry) error {
	// Serialize metadata to JSON
	var metadataJSON []byte
	if logEntry.Metadata != nil {
		var err error
		metadataJSON, err = json.Marshal(logEntry.Metadata)
		if err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}
	}

	// Insert into time-partitioned table
	query := `
		INSERT INTO logs (id, timestamp, level, message, source, metadata)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (id) DO NOTHING
	`

	_, err := db.Exec(ctx, query,
		logEntry.ID,
		logEntry.Timestamp,
		logEntry.Level,
		logEntry.Message,
		logEntry.Source,
		metadataJSON,
	)

	if err != nil {
		return fmt.Errorf("failed to insert log entry: %w", err)
	}

	return nil
}

// Close closes the Kafka consumer
func (c *Consumer) Close() error {
	return c.reader.Close()
}

