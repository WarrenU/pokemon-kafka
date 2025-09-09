package config

import (
	"os"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	// Test with default values
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}

	// Test default values
	if len(cfg.Kafka.Brokers) == 0 {
		t.Error("Expected default Kafka brokers")
	}
	if cfg.Kafka.Topic != "pokemon.cards" {
		t.Errorf("Expected topic 'pokemon.cards', got '%s'", cfg.Kafka.Topic)
	}
	if cfg.API.BaseURL != "https://api.pokemontcg.io/v2" {
		t.Errorf("Expected API base URL 'https://api.pokemontcg.io/v2', got '%s'", cfg.API.BaseURL)
	}
}

func TestLoadConfigWithEnvironmentVariables(t *testing.T) {
	// Set environment variables
	os.Setenv("KAFKA_BROKERS", "test-broker:9092")
	os.Setenv("KAFKA_TOPIC", "test-topic")
	os.Setenv("API_BASE_URL", "https://test-api.com")
	os.Setenv("ENVIRONMENT", "test")
	os.Setenv("CARD_NAMES", "pikachu,mewtwo")

	// Clean up after test
	defer func() {
		os.Unsetenv("KAFKA_BROKERS")
		os.Unsetenv("KAFKA_TOPIC")
		os.Unsetenv("API_BASE_URL")
		os.Unsetenv("ENVIRONMENT")
		os.Unsetenv("CARD_NAMES")
	}()

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}

	// Test environment variable values
	if cfg.Kafka.Brokers[0] != "test-broker:9092" {
		t.Errorf("Expected broker 'test-broker:9092', got '%s'", cfg.Kafka.Brokers[0])
	}
	if cfg.Kafka.Topic != "test-topic" {
		t.Errorf("Expected topic 'test-topic', got '%s'", cfg.Kafka.Topic)
	}
	if cfg.API.BaseURL != "https://test-api.com" {
		t.Errorf("Expected API base URL 'https://test-api.com', got '%s'", cfg.API.BaseURL)
	}
	if cfg.App.Environment != "test" {
		t.Errorf("Expected environment 'test', got '%s'", cfg.App.Environment)
	}
	if len(cfg.App.CardNames) != 2 {
		t.Errorf("Expected 2 card names, got %d", len(cfg.App.CardNames))
	}
}

func TestConfigValidation(t *testing.T) {
	cfg := &Config{
		Kafka: KafkaConfig{
			Brokers: []string{},
			Topic:   "",
		},
		API: APIConfig{
			BaseURL: "",
		},
		App: AppConfig{
			WorkerCount: 0,
			CardNames:   []string{},
		},
	}

	err := cfg.Validate()
	if err == nil {
		t.Error("Expected validation error for empty config")
	}
}

func TestConfigHelperMethods(t *testing.T) {
	cfg := &Config{
		Kafka: KafkaConfig{
			Brokers: []string{"broker1:9092", "broker2:9092"},
			Topic:   "test-topic",
			GroupID: "test-group",
		},
		API: APIConfig{
			BaseURL: "https://api.example.com",
		},
		App: AppConfig{
			Environment: "development",
		},
	}

	// Test GetKafkaBrokers
	brokers := cfg.GetKafkaBrokers()
	if len(brokers) != 2 {
		t.Errorf("Expected 2 brokers, got %d", len(brokers))
	}

	// Test GetKafkaTopic
	topic := cfg.GetKafkaTopic()
	if topic != "test-topic" {
		t.Errorf("Expected topic 'test-topic', got '%s'", topic)
	}

	// Test GetKafkaGroupID
	groupID := cfg.GetKafkaGroupID()
	if groupID != "test-group" {
		t.Errorf("Expected group ID 'test-group', got '%s'", groupID)
	}

	// Test GetAPIURL
	url := cfg.GetAPIURL("cards")
	expected := "https://api.example.com/cards"
	if url != expected {
		t.Errorf("Expected URL '%s', got '%s'", expected, url)
	}

	// Test IsDevelopment
	if !cfg.IsDevelopment() {
		t.Error("Expected IsDevelopment to return true")
	}

	// Test IsProduction
	if cfg.IsProduction() {
		t.Error("Expected IsProduction to return false")
	}
}

func TestDurationParsing(t *testing.T) {
	os.Setenv("KAFKA_WRITE_TIMEOUT", "5s")
	os.Setenv("API_TIMEOUT", "10s")
	defer func() {
		os.Unsetenv("KAFKA_WRITE_TIMEOUT")
		os.Unsetenv("API_TIMEOUT")
	}()

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}

	if cfg.Kafka.WriteTimeout != 5*time.Second {
		t.Errorf("Expected write timeout 5s, got %v", cfg.Kafka.WriteTimeout)
	}
	if cfg.API.Timeout != 10*time.Second {
		t.Errorf("Expected API timeout 10s, got %v", cfg.API.Timeout)
	}
}
