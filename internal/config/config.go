package config

import (
	"fmt"
	"os"
	"strings"
)

type Config struct {
	// Server
	ServerPort  int
	Environment string

	// Kafka
	KafkaBrokers       []string
	KafkaTopic         string
	KafkaConsumerGroup string
	KafkaPartitions    int

	// PostgreSQL
	PostgresDSN string

	// Worker Pool
	WorkerPoolSize int
}

func Load() *Config {
	return &Config{
		ServerPort:  getEnvInt("SERVER_PORT", 8080),
		Environment: getEnv("ENVIRONMENT", "development"),

		KafkaBrokers:       getEnvSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaTopic:         getEnv("KAFKA_TOPIC", "log-events"),
		KafkaConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", "log-processor-group"),
		KafkaPartitions:    getEnvInt("KAFKA_PARTITIONS", 3),

		PostgresDSN: getEnv("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/logdb?sslmode=disable"),

		WorkerPoolSize: getEnvInt("WORKER_POOL_SIZE", 10),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		var result int
		if _, err := fmt.Sscanf(value, "%d", &result); err == nil {
			return result
		}
	}
	return defaultValue
}

func getEnvSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		return strings.Split(value, ",")
	}
	return defaultValue
}

