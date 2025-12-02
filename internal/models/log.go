package models

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// LogEntry represents a single log entry
type LogEntry struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Level     string    `json:"level"`
	Message   string    `json:"message"`
	Source    string    `json:"source"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// BatchLogRequest represents a batch of log entries
type BatchLogRequest struct {
	Logs []LogEntry `json:"logs" binding:"required,min=1,max=1000"`
}

// Validate performs validation on the batch request
func (b *BatchLogRequest) Validate() error {
	if len(b.Logs) == 0 {
		return fmt.Errorf("logs array cannot be empty")
	}
	if len(b.Logs) > 1000 {
		return fmt.Errorf("logs array cannot exceed 1000 entries")
	}

	for i, log := range b.Logs {
		if log.Level == "" {
			return fmt.Errorf("log entry %d: level is required", i)
		}
		if log.Message == "" {
			return fmt.Errorf("log entry %d: message is required", i)
		}
		if log.Timestamp.IsZero() {
			b.Logs[i].Timestamp = time.Now()
		}
		if log.ID == "" {
			b.Logs[i].ID = uuid.New().String()
		}
	}

	return nil
}

