package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"qdrant-lite/pkg/checkpoint"
	"qdrant-lite/pkg/dag"
	"qdrant-lite/pkg/executor"
)

var ErrMissingTask = errors.New("graph node has no registered task")

type Scheduler struct {
	graph *dag.Graph
	tasks map[string]executor.Task
	store checkpoint.Store
	cfg   Config
	stats Stats
}

func New(graph *dag.Graph, tasks map[string]executor.Task, store checkpoint.Store, cfg Config) (*Scheduler, error) {
	for id := range graph.Nodes() {
		if _, ok := tasks[id]; !ok {
			return nil, fmt.Errorf("%w: %s", ErrMissingTask, id)
		}
	}
	return &Scheduler{
		graph: graph,
		tasks: tasks,
		store: store,
		cfg:   cfg,
	}, nil
}

func (s *Scheduler) Run(ctx context.Context) error {
	s.graph.Freeze()
	if _, err := s.graph.TopologicalSort(); err != nil {
		return fmt.Errorf("invalid DAG: %w", err)
	}

	state, err := s.loadOrInit(ctx)
	if err != nil {
		return fmt.Errorf("load checkpoint: %w", err)
	}

	done := make(map[string]bool)
	failed := make(map[string]bool)

	for id, status := range state.Tasks {
		switch status {
		case checkpoint.Completed:
			done[id] = true
		case checkpoint.Failed:
			done[id] = true
			failed[id] = true
		case checkpoint.Skipped:
			done[id] = true
		case checkpoint.Running:
			// Crashed mid-execution — reset to pending for re-execution
			state.Tasks[id] = checkpoint.Pending
		}
	}

	// Re-skip dependents of previously failed tasks on recovery
	for id := range failed {
		s.skipDependents(id, state, done)
	}

	for {
		ready := s.graph.Ready(done)
		if len(ready) == 0 {
			break
		}

		pool := executor.NewPool(ctx, min(s.cfg.PoolSize, len(ready)), len(ready))

		for _, id := range ready {
			id := id
			task := s.tasks[id]
			state.Tasks[id] = checkpoint.Running
			s.cfg.Logger.Info("task started", slog.String("task", id))

			pool.Submit(id, executor.TaskFunc(func(ctx context.Context) error {
				taskCtx, cancel := context.WithTimeout(ctx, s.cfg.TaskTimeout)
				defer cancel()
				return task.Execute(taskCtx)
			}))
		}

		pool.Close()

		for r := range pool.Results() {
			if r.Err != nil {
				s.cfg.Logger.Error("task failed", slog.String("task", r.ID), slog.String("error", r.Err.Error()))
				failed[r.ID] = true
				state.Tasks[r.ID] = checkpoint.Failed
				state.Errors[r.ID] = r.Err.Error()
				s.stats.TasksFailed.Add(1)
				s.skipDependents(r.ID, state, done)
			} else {
				s.cfg.Logger.Info("task completed", slog.String("task", r.ID))
				state.Tasks[r.ID] = checkpoint.Completed
				s.stats.TasksExecuted.Add(1)
			}
			done[r.ID] = true
		}

		state.UpdatedAt = time.Now()
		if saveErr := s.store.Save(ctx, state); saveErr != nil {
			return fmt.Errorf("save checkpoint: %w", saveErr)
		}
		s.stats.CheckpointsWritten.Add(1)
	}

	var errs []error
	for id, status := range state.Tasks {
		if status == checkpoint.Failed {
			msg := state.Errors[id]
			if msg == "" {
				msg = "unknown error"
			}
			errs = append(errs, fmt.Errorf("task %s: %s", id, msg))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("DAG execution failed: %w", errors.Join(errs...))
	}
	return nil
}

// Aggressive skip policy: if a task fails, all transitive
// dependents are skipped regardless of alternative paths.
// This prevents executing tasks with incomplete input data.
func (s *Scheduler) skipDependents(id string, state *checkpoint.State, done map[string]bool) {
	for _, dep := range s.graph.Dependents(id) {
		if done[dep] {
			continue
		}
		done[dep] = true
		state.Tasks[dep] = checkpoint.Skipped
		s.stats.TasksSkipped.Add(1)
		s.cfg.Logger.Info("task skipped", slog.String("task", dep), slog.String("cause", id))
	}
}

func (s *Scheduler) loadOrInit(ctx context.Context) (*checkpoint.State, error) {
	state, err := s.store.Load(ctx, s.cfg.DAGID)
	if errors.Is(err, checkpoint.ErrNotFound) {
		state = &checkpoint.State{
			DAGID:     s.cfg.DAGID,
			Tasks:     make(map[string]checkpoint.TaskStatus),
			Errors:    make(map[string]string),
			StartedAt: time.Now(),
			UpdatedAt: time.Now(),
		}
		for id := range s.graph.Nodes() {
			state.Tasks[id] = checkpoint.Pending
		}
		return state, nil
	}
	return state, err
}

func (s *Scheduler) Stats() StatsSnapshot {
	return s.stats.Snapshot()
}
