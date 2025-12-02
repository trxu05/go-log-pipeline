package worker

import (
	"context"
	"sync"

	"github.com/sirupsen/logrus"
	"github.com/trxu05/go-log-pipeline/internal/models"
	"github.com/trxu05/go-log-pipeline/internal/kafka"
)

// Pool manages a pool of workers for processing log entries
type Pool struct {
	size       int
	jobQueue   chan models.LogEntry
	producer   *kafka.Producer
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
}

// NewPool creates a new worker pool
func NewPool(size int, producer *kafka.Producer) *Pool {
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{
		size:     size,
		jobQueue: make(chan models.LogEntry, size*2), // Buffer for better throughput
		producer: producer,
		ctx:      ctx,
		cancel:   cancel,
	}
}

// Start starts the worker pool
func (p *Pool) Start() {
	for i := 0; i < p.size; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
	logrus.WithField("size", p.size).Info("Worker pool started")
}

// Stop stops the worker pool gracefully
func (p *Pool) Stop() {
	logrus.Info("Stopping worker pool...")
	close(p.jobQueue)
	p.cancel()
	p.wg.Wait()
	logrus.Info("Worker pool stopped")
}

// Submit submits a log entry to the worker pool
func (p *Pool) Submit(logEntry models.LogEntry) {
	select {
	case p.jobQueue <- logEntry:
		// Successfully queued
	case <-p.ctx.Done():
		logrus.Warn("Worker pool is shutting down, dropping log entry")
	default:
		// Queue is full, log warning but don't block
		logrus.Warn("Worker pool queue is full, dropping log entry")
	}
}

// worker is the worker goroutine that processes log entries
func (p *Pool) worker(id int) {
	defer p.wg.Done()

	logrus.WithField("worker_id", id).Debug("Worker started")

	for {
		select {
		case logEntry, ok := <-p.jobQueue:
			if !ok {
				logrus.WithField("worker_id", id).Debug("Worker stopping (queue closed)")
				return
			}

			// Process the log entry by publishing to Kafka
			if err := p.producer.Publish(logEntry); err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{
					"worker_id": id,
					"log_id":    logEntry.ID,
				}).Error("Failed to publish log entry to Kafka")
			} else {
				logrus.WithFields(logrus.Fields{
					"worker_id": id,
					"log_id":    logEntry.ID,
				}).Debug("Log entry published to Kafka")
			}

		case <-p.ctx.Done():
			logrus.WithField("worker_id", id).Debug("Worker stopping (context cancelled)")
			return
		}
	}
}

