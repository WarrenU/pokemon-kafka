package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all configuration for the application
type Config struct {
	Kafka   KafkaConfig   `json:"kafka"`
	API     APIConfig     `json:"api"`
	App     AppConfig     `json:"app"`
	Logging LoggingConfig `json:"logging"`
}

// KafkaConfig holds Kafka-specific configuration
type KafkaConfig struct {
	Brokers       []string      `json:"brokers"`
	Topic         string        `json:"topic"`
	GroupID       string        `json:"group_id"`
	WriteTimeout  time.Duration `json:"write_timeout"`
	ReadTimeout   time.Duration `json:"read_timeout"`
	BatchSize     int           `json:"batch_size"`
	BatchTimeout  time.Duration `json:"batch_timeout"`
	RequiredAcks  int           `json:"required_acks"`
	RetryAttempts int           `json:"retry_attempts"`
}

// APIConfig holds API-specific configuration
type APIConfig struct {
	BaseURL    string        `json:"base_url"`
	APIKey     string        `json:"api_key"`
	Timeout    time.Duration `json:"timeout"`
	MaxRetries int           `json:"max_retries"`
	RetryDelay time.Duration `json:"retry_delay"`
}

// AppConfig holds application-specific configuration
type AppConfig struct {
	Environment string   `json:"environment"`
	CardNames   []string `json:"card_names"`
	WorkerCount int      `json:"worker_count"`
}

// LoggingConfig holds logging configuration
type LoggingConfig struct {
	Level  string `json:"level"`
	Format string `json:"format"`
}

// LoadConfig loads configuration from environment variables with sensible defaults
func LoadConfig() (*Config, error) {
	config := &Config{
		Kafka: KafkaConfig{
			Brokers:       getStringSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
			Topic:         getString("KAFKA_TOPIC", "pokemon.cards"),
			GroupID:       getString("KAFKA_GROUP_ID", "pokemon-consumer-group"),
			WriteTimeout:  getDuration("KAFKA_WRITE_TIMEOUT", 10*time.Second),
			ReadTimeout:   getDuration("KAFKA_READ_TIMEOUT", 10*time.Second),
			BatchSize:     getInt("KAFKA_BATCH_SIZE", 100),
			BatchTimeout:  getDuration("KAFKA_BATCH_TIMEOUT", 1*time.Second),
			RequiredAcks:  getInt("KAFKA_REQUIRED_ACKS", 1),
			RetryAttempts: getInt("KAFKA_RETRY_ATTEMPTS", 3),
		},
		API: APIConfig{
			BaseURL:    getString("API_BASE_URL", "https://api.pokemontcg.io/v2"),
			APIKey:     getString("API_KEY", ""),
			Timeout:    getDuration("API_TIMEOUT", 30*time.Second),
			MaxRetries: getInt("API_MAX_RETRIES", 3),
			RetryDelay: getDuration("API_RETRY_DELAY", 1*time.Second),
		},
		App: AppConfig{
			Environment: getString("ENVIRONMENT", "development"),
			CardNames:   getStringSlice("CARD_NAMES", []string{"charizard", "blastoise", "venusaur", "pikachu"}),
			WorkerCount: getInt("WORKER_COUNT", 4),
		},
		Logging: LoggingConfig{
			Level:  getString("LOG_LEVEL", "info"),
			Format: getString("LOG_FORMAT", "json"),
		},
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return config, nil
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka brokers cannot be empty")
	}

	if c.Kafka.Topic == "" {
		return fmt.Errorf("kafka topic cannot be empty")
	}

	if c.API.BaseURL == "" {
		return fmt.Errorf("api base url cannot be empty")
	}

	if c.App.WorkerCount <= 0 {
		return fmt.Errorf("worker count must be greater than 0")
	}

	if len(c.App.CardNames) == 0 {
		return fmt.Errorf("card names cannot be empty")
	}

	return nil
}

// GetKafkaBrokers returns Kafka brokers as a string slice
func (c *Config) GetKafkaBrokers() []string {
	return c.Kafka.Brokers
}

// GetKafkaTopic returns the Kafka topic name
func (c *Config) GetKafkaTopic() string {
	return c.Kafka.Topic
}

// GetKafkaGroupID returns the Kafka consumer group ID
func (c *Config) GetKafkaGroupID() string {
	return c.Kafka.GroupID
}

// GetAPIURL returns the full API URL for a given endpoint
func (c *Config) GetAPIURL(endpoint string) string {
	baseURL := strings.TrimSuffix(c.API.BaseURL, "/")
	endpoint = strings.TrimPrefix(endpoint, "/")
	return fmt.Sprintf("%s/%s", baseURL, endpoint)
}

// IsDevelopment returns true if running in development environment
func (c *Config) IsDevelopment() bool {
	return c.App.Environment == "development"
}

// IsProduction returns true if running in production environment
func (c *Config) IsProduction() bool {
	return c.App.Environment == "production"
}

// Helper functions for environment variable parsing

func getString(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getDuration(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

func getStringSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		return strings.Split(value, ",")
	}
	return defaultValue
}
