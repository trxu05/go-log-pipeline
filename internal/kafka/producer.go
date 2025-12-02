package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
	"github.com/trxu05/go-log-pipeline/internal/models"
)

// Producer handles publishing log entries to Kafka
type Producer struct {
	writer *kafka.Writer
	topic  string
}

// NewProducer creates a new Kafka producer
func NewProducer(brokers []string, topic string) (*Producer, error) {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{}, // Distribute messages across partitions
		BatchSize:    100,                  // Batch writes for better throughput
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne, // Wait for leader acknowledgment
		Async:        false,              // Synchronous writes for reliability
	}

	logrus.WithFields(logrus.Fields{
		"brokers": brokers,
		"topic":   topic,
	}).Info("Kafka producer initialized")

	return &Producer{
		writer: writer,
		topic:  topic,
	}, nil
}

// Publish publishes a log entry to Kafka
func (p *Producer) Publish(logEntry models.LogEntry) error {
	// Serialize log entry to JSON
	data, err := json.Marshal(logEntry)
	if err != nil {
		return fmt.Errorf("failed to marshal log entry: %w", err)
	}

	// Create Kafka message
	message := kafka.Message{
		Key:   []byte(logEntry.ID), // Use log ID as key for partitioning
		Value: data,
		Time:  time.Now(),
	}

	// Write message to Kafka
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := p.writer.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("failed to write message to Kafka: %w", err)
	}

	return nil
}

// Close closes the Kafka producer
func (p *Producer) Close() error {
	return p.writer.Close()
}

