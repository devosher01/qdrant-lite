package scheduler

import (
	"log/slog"
	"time"
)

type Config struct {
	DAGID       string
	PoolSize    int
	TaskTimeout time.Duration
	Logger      *slog.Logger
}

func DefaultConfig(dagID string) Config {
	return Config{
		DAGID:       dagID,
		PoolSize:    4,
		TaskTimeout: 30 * time.Second,
		Logger:      slog.Default(),
	}
}
