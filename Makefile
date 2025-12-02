.PHONY: build build-ingestion build-processor run run-ingestion run-processor test clean docker-up docker-down docker-logs

# Build both services
build: build-ingestion build-processor

# Build ingestion service
build-ingestion:
	go build -o bin/ingestion ./cmd/ingestion

# Build processor service
build-processor:
	go build -o bin/processor ./cmd/processor

# Run ingestion service locally
run-ingestion:
	go run ./cmd/ingestion/main.go

# Run processor service locally
run-processor:
	go run ./cmd/processor/main.go

# Run both services (requires separate terminals)
run: run-ingestion run-processor

# Run tests
test:
	go test ./...

# Clean build artifacts
clean:
	rm -rf bin/

# Start Docker services
docker-up:
	docker-compose up -d

# Stop Docker services
docker-down:
	docker-compose down

# View Docker logs
docker-logs:
	docker-compose logs -f

# View logs for specific service
docker-logs-ingestion:
	docker-compose logs -f ingestion

docker-logs-processor:
	docker-compose logs -f processor

# Restart services
docker-restart:
	docker-compose restart

# Full setup: start infrastructure and build services
setup: docker-up
	@echo "Waiting for services to be ready..."
	@sleep 10
	@echo "Services are ready!"

