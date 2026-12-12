// Package config reads engine settings from the environment.
package config

import (
	"log/slog"
	"os"
	"strings"
)

// Config holds every setting the engine reads at startup.
type Config struct {
	Addr             string
	DBPath           string
	EvalToken        string
	TwelveDataAPIKey string
	TwelveDataWSURL  string
	LogLevel         slog.Level
}

// FromEnv reads the config, falling back to defaults for local runs.
func FromEnv() Config {
	c := Config{
		Addr:             ":" + env("PORT", "8080"),
		DBPath:           env("DB_PATH", "data/engine.db"),
		EvalToken:        os.Getenv("EVAL_TOKEN"),
		TwelveDataAPIKey: os.Getenv("TWELVE_DATA_API_KEY"),
		TwelveDataWSURL:  env("TWELVE_DATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"),
	}
	if err := c.LogLevel.UnmarshalText([]byte(strings.ToUpper(env("LOG_LEVEL", "info")))); err != nil {
		c.LogLevel = slog.LevelInfo
	}
	return c
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
