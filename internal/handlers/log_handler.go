package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	"github.com/trxu05/go-log-pipeline/internal/models"
	"github.com/trxu05/go-log-pipeline/internal/worker"
)

type LogHandler struct {
	workerPool *worker.Pool
}

func NewLogHandler(workerPool *worker.Pool) *LogHandler {
	return &LogHandler{
		workerPool: workerPool,
	}
}

// HandleBatchLogs handles batch log submission requests
func (h *LogHandler) HandleBatchLogs(c *gin.Context) {
	var req models.BatchLogRequest

	if err := c.ShouldBindJSON(&req); err != nil {
		logrus.WithError(err).Warn("Invalid request body")
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid request body",
			"details": err.Error(),
		})
		return
	}

	// Validate the batch request
	if err := req.Validate(); err != nil {
		logrus.WithError(err).Warn("Validation failed")
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Validation failed",
			"details": err.Error(),
		})
		return
	}

	// Submit logs to worker pool asynchronously
	for _, logEntry := range req.Logs {
		h.workerPool.Submit(logEntry)
	}

	logrus.WithField("count", len(req.Logs)).Info("Batch logs submitted to worker pool")

	c.JSON(http.StatusAccepted, gin.H{
		"message": "Logs accepted for processing",
		"count":   len(req.Logs),
	})
}

