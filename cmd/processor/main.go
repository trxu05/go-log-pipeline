package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/trxu05/go-log-pipeline/internal/config"
	"github.com/trxu05/go-log-pipeline/internal/kafka"
	"github.com/trxu05/go-log-pipeline/internal/postgres"
)

func main() {
	// Load configuration
	cfg := config.Load()

	// Initialize logger
	logrus.SetFormatter(&logrus.JSONFormatter{})
	logrus.SetLevel(logrus.InfoLevel)

	// Initialize PostgreSQL connection
	db, err := postgres.NewConnection(cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("Failed to connect to PostgreSQL: %v", err)
	}
	defer db.Close()

	// Start consuming messages
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Process messages in parallel using goroutines (one per partition)
	for i := 0; i < cfg.KafkaPartitions; i++ {
		consumer, err := kafka.NewConsumer(
			cfg.KafkaBrokers,
			cfg.KafkaTopic,
			cfg.KafkaConsumerGroup,
			i, // partition number
		)
		if err != nil {
			log.Fatalf("Failed to create Kafka consumer for partition %d: %v", i, err)
		}

		go func(partition int, consumer *kafka.Consumer) {
			defer consumer.Close()
			if err := consumer.Consume(ctx, db); err != nil {
				logrus.Errorf("Consumer error on partition %d: %v", partition, err)
			}
		}(i, consumer)
	}

	logrus.Info("Log processor started, consuming from Kafka...")

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logrus.Info("Shutting down processor...")
	cancel()

	// Give consumers time to finish
	time.Sleep(5 * time.Second)
	logrus.Info("Processor exited")
}

