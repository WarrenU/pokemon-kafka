package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"pokemon-kafka/pkg/config"
	"pokemon-kafka/pkg/model"

	"github.com/segmentio/kafka-go"
)

type APIResponse struct {
	Data []model.Card `json:"data"`
}

func fetchCard(name string, cfg *config.Config) (*model.Card, error) {
	url := fmt.Sprintf("%s/cards?q=name:%s", cfg.GetAPIURL(""), name)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.API.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	if cfg.API.APIKey != "" {
		req.Header.Set("X-Api-Key", cfg.API.APIKey)
	}

	client := &http.Client{
		Timeout: cfg.API.Timeout,
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to make request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("API returned status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var apiResp APIResponse
	if err := json.Unmarshal(body, &apiResp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	if len(apiResp.Data) == 0 {
		return nil, fmt.Errorf("no card found for name: %s", name)
	}

	return &apiResp.Data[0], nil
}

func main() {
	// Load configuration
	cfg, err := config.LoadConfig()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	log.Printf("Starting Pokemon Kafka Producer with config: %+v", cfg)

	// Create Kafka writer with configuration
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:      cfg.GetKafkaBrokers(),
		Topic:        cfg.GetKafkaTopic(),
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: cfg.Kafka.WriteTimeout,
		ReadTimeout:  cfg.Kafka.ReadTimeout,
		BatchSize:    cfg.Kafka.BatchSize,
		BatchTimeout: cfg.Kafka.BatchTimeout,
		RequiredAcks: cfg.Kafka.RequiredAcks,
		Async:        false, // Ensure messages are written synchronously
	})
	defer writer.Close()

	// Create channels for results and errors
	results := make(chan *model.Card, len(cfg.App.CardNames))
	errors := make(chan error, len(cfg.App.CardNames))

	// Start workers to fetch cards concurrently
	for _, name := range cfg.App.CardNames {
		go func(n string) {
			card, err := fetchCard(n, cfg)
			if err != nil {
				errors <- fmt.Errorf("error fetching card %s: %w", n, err)
				return
			}
			results <- card
		}(name)
	}

	// Process results
	successCount := 0
	errorCount := 0

	for i := 0; i < len(cfg.App.CardNames); i++ {
		select {
		case card := <-results:
			cardJson, err := json.Marshal(card)
			if err != nil {
				log.Printf("Failed to marshal card %s: %v", card.Name, err)
				errorCount++
				continue
			}

			msg := kafka.Message{
				Key:   []byte(card.Name),
				Value: cardJson,
				Time:  time.Now(),
			}

			ctx, cancel := context.WithTimeout(context.Background(), cfg.Kafka.WriteTimeout)
			if err := writer.WriteMessages(ctx, msg); err != nil {
				log.Printf("Failed to write message for card %s: %v", card.Name, err)
				errorCount++
			} else {
				log.Printf("Successfully published: %s (ID: %s)", card.Name, card.ID)
				successCount++
			}
			cancel()

		case err := <-errors:
			log.Printf("Error: %v", err)
			errorCount++
		}
	}

	log.Printf("Producer completed. Success: %d, Errors: %d", successCount, errorCount)
}
