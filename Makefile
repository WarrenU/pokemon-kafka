# Pokemon Kafka Project Makefile

.PHONY: help build run-producer run-consumer clean test docker-up docker-down

# Default target
help:
	@echo "Pokemon Kafka Project"
	@echo "===================="
	@echo ""
	@echo "Available targets:"
	@echo "  build          - Build both producer and consumer"
	@echo "  run-producer   - Run the producer with default config"
	@echo "  run-consumer   - Run the consumer with default config"
	@echo "  run-dev        - Run both producer and consumer in development mode"
	@echo "  clean          - Clean build artifacts"
	@echo "  test           - Run tests"
	@echo "  docker-up      - Start Kafka with Docker Compose"
	@echo "  docker-down    - Stop Kafka"
	@echo "  setup          - Initial setup (download dependencies)"
	@echo ""
	@echo "Environment variables:"
	@echo "  ENVIRONMENT    - Set to 'development', 'staging', or 'production'"
	@echo "  KAFKA_BROKERS  - Comma-separated list of Kafka brokers"
	@echo "  CARD_NAMES     - Comma-separated list of Pokemon card names"
	@echo ""
	@echo "Examples:"
	@echo "  make run-producer ENVIRONMENT=production"
	@echo "  make run-consumer KAFKA_BROKERS=broker1:9092,broker2:9092"

# Build targets
build:
	@echo "Building producer..."
	cd producer && go build -o ../bin/producer main.go
	@echo "Building consumer..."
	cd consumer && go build -o ../bin/consumer main.go
	@echo "Build complete!"

# Setup
setup:
	@echo "Setting up project..."
	go mod tidy
	cd producer && go mod tidy
	cd consumer && go mod tidy
	@echo "Setup complete!"

# Run targets
run-producer:
	@echo "Starting producer..."
	cd producer && go run main.go

run-consumer:
	@echo "Starting consumer..."
	cd consumer && go run main.go

# Development mode with environment variables
run-dev:
	@echo "Starting in development mode..."
	@echo "Starting consumer in background..."
	cd consumer && go run main.go &
	@sleep 2
	@echo "Starting producer..."
	cd producer && go run main.go
	@echo "Stopping consumer..."
	@pkill -f "go run main.go"

# Production mode
run-prod:
	@echo "Starting in production mode..."
	ENVIRONMENT=production make run-consumer &
	@sleep 2
	ENVIRONMENT=production make run-producer

# Docker targets
docker-up:
	@echo "Starting Kafka with Docker Compose..."
	docker-compose up -d
	@echo "Waiting for Kafka to be ready..."
	@sleep 10
	@echo "Kafka is ready!"

docker-down:
	@echo "Stopping Kafka..."
	docker-compose down

# Test targets
test:
	@echo "Running tests..."
	go test ./...

# Clean targets
clean:
	@echo "Cleaning build artifacts..."
	rm -rf bin/
	go clean

# Development helpers
dev-setup: docker-up setup
	@echo "Development environment ready!"

dev-clean: docker-down clean
	@echo "Development environment cleaned!"

# Show configuration
show-config:
	@echo "Current configuration:"
	@echo "ENVIRONMENT: $(or $(ENVIRONMENT), development)"
	@echo "KAFKA_BROKERS: $(or $(KAFKA_BROKERS), localhost:9092)"
	@echo "KAFKA_TOPIC: $(or $(KAFKA_TOPIC), pokemon.cards)"
	@echo "CARD_NAMES: $(or $(CARD_NAMES), charizard,blastoise,venusaur,pikachu)"
