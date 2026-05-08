package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"
)

// Config holds all service configuration, loaded from environment variables.
type Config struct {
	Port            string
	GracePeriod     time.Duration
	SlackWebhookURL string
	LogLevel        slog.Level
}

// Load reads configuration from environment variables with sensible defaults.
// Returns an error if critical validation fails.
func Load() (*Config, error) {
	cfg := &Config{
		Port:            getEnv("PORT", "8080"),
		SlackWebhookURL: getEnv("SLACK_WEBHOOK_URL", ""),
	}

	// Parse grace period
	graceSec, err := strconv.Atoi(getEnv("GRACE_PERIOD_SECONDS", "10"))
	if err != nil {
		return nil, fmt.Errorf("invalid GRACE_PERIOD_SECONDS: %w", err)
	}
	cfg.GracePeriod = time.Duration(graceSec) * time.Second

	// Parse log level
	switch getEnv("LOG_LEVEL", "info") {
	case "debug":
		cfg.LogLevel = slog.LevelDebug
	case "info":
		cfg.LogLevel = slog.LevelInfo
	case "warn":
		cfg.LogLevel = slog.LevelWarn
	case "error":
		cfg.LogLevel = slog.LevelError
	default:
		cfg.LogLevel = slog.LevelInfo
	}

	return cfg, nil
}

// Validate checks that the configuration is usable and logs warnings for missing optional values.
func (c *Config) Validate() {
	if c.SlackWebhookURL == "" {
		slog.Warn("SLACK_WEBHOOK_URL not set — Slack delivery will log to stdout instead")
	}
	slog.Info("configuration loaded",
		"port", c.Port,
		"grace_period", c.GracePeriod,
		"slack_configured", c.SlackWebhookURL != "",
	)
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return fallback
}
