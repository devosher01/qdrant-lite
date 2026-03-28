package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"qdrant-lite/pkg/checkpoint"
	"qdrant-lite/pkg/dag"
	"qdrant-lite/pkg/executor"
	"qdrant-lite/pkg/scheduler"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	g := dag.New()
	g.AddNode("fetch")
	g.AddNode("parse")
	g.AddNode("validate")
	g.AddNode("transform")
	g.AddNode("load")

	g.AddEdge("fetch", "parse")
	g.AddEdge("parse", "validate")
	g.AddEdge("parse", "transform")
	g.AddEdge("validate", "load")
	g.AddEdge("transform", "load")

	tasks := map[string]executor.Task{
		"fetch":     makeTask("fetch", 100*time.Millisecond),
		"parse":     makeTask("parse", 50*time.Millisecond),
		"validate":  makeTask("validate", 80*time.Millisecond),
		"transform": makeTask("transform", 120*time.Millisecond),
		"load":      makeTask("load", 60*time.Millisecond),
	}

	store := checkpoint.NewMemoryStore()
	cfg := scheduler.DefaultConfig("example-pipeline")
	cfg.PoolSize = 2
	cfg.Logger = logger

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	s, err := scheduler.New(g, tasks, store, cfg)
	if err != nil {
		logger.Error("scheduler init failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	if err := s.Run(ctx); err != nil {
		logger.Error("pipeline failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	snap := s.Stats()
	logger.Info("pipeline complete",
		slog.Uint64("executed", snap.TasksExecuted),
		slog.Uint64("failed", snap.TasksFailed),
		slog.Uint64("skipped", snap.TasksSkipped),
		slog.Uint64("checkpoints", snap.CheckpointsWritten),
	)
}

func makeTask(name string, duration time.Duration) executor.Task {
	return executor.TaskFunc(func(ctx context.Context) error {
		fmt.Printf("[%s] running\n", name)
		select {
		case <-time.After(duration):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}
