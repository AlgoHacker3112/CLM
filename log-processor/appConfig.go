// config/config.go
package main

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3" // Or use github.com/spf13/viper
)

// KafkaConfig holds Kafka-specific configuration
type KafkaConfig struct {
	Broker        string `yaml:"broker"`
	Topic         string `yaml:"topic"`
	ConsumerGroup string `yaml:"consumerGroup"`
}

// AppConfig holds the overall application configuration
type AppConfig struct {
	Kafka KafkaConfig `yaml:"kafka"`
	// Add other configurations here, e.g., database, server settings
	ServerPort int `yaml:"serverPort"`
	LogLevel   string `yaml:"logLevel"`
}

// LoadConfig reads configuration from a YAML file
func LoadConfig(filePath string) (*AppConfig, error) {
	config := &AppConfig{}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file '%s': %w", filePath, err)
	}

	err = yaml.v3.Unmarshal(data, config)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal config data from '%s': %w", filePath, err)
	}

	return config, nil
}