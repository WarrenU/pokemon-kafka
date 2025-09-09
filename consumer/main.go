package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"pokemon-kafka/pkg/config"
	"pokemon-kafka/pkg/model"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Load configuration
	cfg, err := config.LoadConfig()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	log.Printf("Starting Pokemon Kafka Consumer with config: %+v", cfg)

	// Create Kafka reader with configuration
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.GetKafkaBrokers(),
		Topic:          cfg.GetKafkaTopic(),
		GroupID:        cfg.GetKafkaGroupID(),
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})
	defer reader.Close()

	// Set up graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Received shutdown signal, gracefully shutting down...")
		cancel()
	}()

	log.Println("Consumer started, waiting for messages...")
	log.Printf("Connected to Kafka brokers: %v", cfg.GetKafkaBrokers())
	log.Printf("Consuming from topic: %s", cfg.GetKafkaTopic())
	log.Printf("Consumer group: %s", cfg.GetKafkaGroupID())

	messageCount := 0
	errorCount := 0

	// Main message processing loop
	for {
		select {
		case <-ctx.Done():
			log.Printf("Consumer shutting down. Processed %d messages, %d errors", messageCount, errorCount)
			return
		default:
			// Read message with timeout
			msgCtx, msgCancel := context.WithTimeout(ctx, cfg.Kafka.ReadTimeout)
			m, err := reader.ReadMessage(msgCtx)
			msgCancel()

			if err != nil {
				if err == context.Canceled {
					log.Println("Context canceled, shutting down...")
					return
				}
				log.Printf("Error reading message: %v", err)
				errorCount++
				time.Sleep(time.Second) // Brief pause before retry
				continue
			}

			// Process the message
			if err := processMessage(m, cfg); err != nil {
				log.Printf("Error processing message: %v", err)
				errorCount++
				continue
			}

			messageCount++
			if messageCount%10 == 0 {
				log.Printf("Processed %d messages successfully", messageCount)
			}
		}
	}
}

func processMessage(m kafka.Message, _ *config.Config) error {
	var card model.Card
	if err := json.Unmarshal(m.Value, &card); err != nil {
		return fmt.Errorf("failed to unmarshal card: %w", err)
	}

	// Log the consumed card with more detail
	log.Printf("Consumed card: Name=%s, ID=%s, Set=%s, Rarity=%s, Market Price=$%.2f",
		card.Name,
		card.ID,
		card.Set.Name,
		card.Rarity,
		getMarketPrice(card),
	)

	// In a real application, you might:
	// - Store the card in a database
	// - Send notifications
	// - Update analytics
	// - Trigger other business logic

	return nil
}

func getMarketPrice(card model.Card) float64 {
	if card.TCGPlayer.Prices != nil {
		if price, exists := card.TCGPlayer.Prices["normal"]; exists {
			return price.Market
		}
		// Try other price types if normal doesn't exist
		for _, price := range card.TCGPlayer.Prices {
			return price.Market
		}
	}
	return 0.0
}
