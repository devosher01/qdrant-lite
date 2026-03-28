package scheduler_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"qdrant-lite/pkg/checkpoint"
	"qdrant-lite/pkg/dag"
	"qdrant-lite/pkg/executor"
	"qdrant-lite/pkg/scheduler"
)

func newTestConfig(dagID string) scheduler.Config {
	cfg := scheduler.DefaultConfig(dagID)
	cfg.Logger = slog.Default()
	return cfg
}

func TestScheduler_LinearDAG(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddEdge("a", "b")
	g.AddEdge("b", "c")

	var order []string
	var mu sync.Mutex
	makeTask := func(id string) executor.Task {
		return executor.TaskFunc(func(ctx context.Context) error {
			mu.Lock()
			order = append(order, id)
			mu.Unlock()
			return nil
		})
	}

	tasks := map[string]executor.Task{
		"a": makeTask("a"),
		"b": makeTask("b"),
		"c": makeTask("c"),
	}

	cfg := newTestConfig("test-linear")
	cfg.PoolSize = 1
	store := checkpoint.NewMemoryStore()

	s, err := scheduler.New(g, tasks, store, cfg)
	if err != nil {
		t.Fatalf("new scheduler: %v", err)
	}
	if err := s.Run(t.Context()); err != nil {
		t.Fatalf("run: %v", err)
	}

	if len(order) != 3 || order[0] != "a" || order[1] != "b" || order[2] != "c" {
		t.Fatalf("expected [a b c], got %v", order)
	}

	snap := s.Stats()
	if snap.TasksExecuted != 3 {
		t.Errorf("tasks executed: got %d, want 3", snap.TasksExecuted)
	}
}

func TestScheduler_ParallelExecution(t *testing.T) {
	g := dag.New()
	g.AddNode("root")
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddEdge("root", "a")
	g.AddEdge("root", "b")
	g.AddEdge("root", "c")

	var concurrent atomic.Int64
	var maxConcurrent atomic.Int64

	var barrier sync.WaitGroup
	barrier.Add(3)

	makeTask := func() executor.Task {
		return executor.TaskFunc(func(ctx context.Context) error {
			c := concurrent.Add(1)
			for {
				old := maxConcurrent.Load()
				if c <= old || maxConcurrent.CompareAndSwap(old, c) {
					break
				}
			}
			barrier.Done()
			barrier.Wait()
			concurrent.Add(-1)
			return nil
		})
	}

	tasks := map[string]executor.Task{
		"root": executor.TaskFunc(func(ctx context.Context) error { return nil }),
		"a":    makeTask(),
		"b":    makeTask(),
		"c":    makeTask(),
	}

	cfg := newTestConfig("test-parallel")
	cfg.PoolSize = 3
	store := checkpoint.NewMemoryStore()

	s, _ := scheduler.New(g, tasks, store, cfg)
	if err := s.Run(t.Context()); err != nil {
		t.Fatalf("run: %v", err)
	}

	if maxConcurrent.Load() < 2 {
		t.Errorf("expected parallel execution, max concurrent: %d", maxConcurrent.Load())
	}
}

func TestScheduler_PartialFailure(t *testing.T) {
	//   a
	//  / \
	// b   c
	// |
	// d
	// b fails -> d skipped, c still runs
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddNode("d")
	g.AddEdge("a", "b")
	g.AddEdge("a", "c")
	g.AddEdge("b", "d")

	tasks := map[string]executor.Task{
		"a": executor.TaskFunc(func(ctx context.Context) error { return nil }),
		"b": executor.TaskFunc(func(ctx context.Context) error { return fmt.Errorf("b failed") }),
		"c": executor.TaskFunc(func(ctx context.Context) error { return nil }),
		"d": executor.TaskFunc(func(ctx context.Context) error { return nil }),
	}

	cfg := newTestConfig("test-partial")
	cfg.PoolSize = 1
	store := checkpoint.NewMemoryStore()

	s, _ := scheduler.New(g, tasks, store, cfg)
	err := s.Run(t.Context())
	if err == nil {
		t.Fatal("expected error from partial failure")
	}

	snap := s.Stats()
	if snap.TasksFailed != 1 {
		t.Errorf("tasks failed: got %d, want 1", snap.TasksFailed)
	}
	if snap.TasksSkipped != 1 {
		t.Errorf("tasks skipped: got %d, want 1 (d depends on b)", snap.TasksSkipped)
	}
	if snap.TasksExecuted != 2 {
		t.Errorf("tasks executed: got %d, want 2 (a and c)", snap.TasksExecuted)
	}
}

func TestScheduler_CheckpointRecovery(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddEdge("a", "b")
	g.AddEdge("a", "c")

	var bCount atomic.Int64
	tasks := map[string]executor.Task{
		"a": executor.TaskFunc(func(ctx context.Context) error { return nil }),
		"b": executor.TaskFunc(func(ctx context.Context) error {
			bCount.Add(1)
			return nil
		}),
		"c": executor.TaskFunc(func(ctx context.Context) error { return nil }),
	}

	store := checkpoint.NewMemoryStore()

	store.Save(t.Context(), &checkpoint.State{
		DAGID: "test-recovery",
		Tasks: map[string]checkpoint.TaskStatus{
			"a": checkpoint.Completed,
			"b": checkpoint.Pending,
			"c": checkpoint.Pending,
		},
		Errors: map[string]string{},
	})

	cfg := newTestConfig("test-recovery")
	cfg.PoolSize = 2

	s, _ := scheduler.New(g, tasks, store, cfg)
	if err := s.Run(t.Context()); err != nil {
		t.Fatalf("run: %v", err)
	}

	if v := bCount.Load(); v != 1 {
		t.Errorf("b should execute once, got %d", v)
	}

	snap := s.Stats()
	if snap.TasksExecuted != 2 {
		t.Errorf("tasks executed: got %d, want 2 (b and c)", snap.TasksExecuted)
	}
}

func TestScheduler_RecoveryFromRunningState(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddEdge("a", "b")

	var aCount atomic.Int64
	tasks := map[string]executor.Task{
		"a": executor.TaskFunc(func(ctx context.Context) error {
			aCount.Add(1)
			return nil
		}),
		"b": executor.TaskFunc(func(ctx context.Context) error { return nil }),
	}

	store := checkpoint.NewMemoryStore()

	// Simulate crash while "a" was running
	store.Save(t.Context(), &checkpoint.State{
		DAGID: "test-running-recovery",
		Tasks: map[string]checkpoint.TaskStatus{
			"a": checkpoint.Running,
			"b": checkpoint.Pending,
		},
		Errors: map[string]string{},
	})

	cfg := newTestConfig("test-running-recovery")
	s, _ := scheduler.New(g, tasks, store, cfg)
	if err := s.Run(t.Context()); err != nil {
		t.Fatalf("run: %v", err)
	}

	if v := aCount.Load(); v != 1 {
		t.Errorf("a should re-execute after crash recovery, got %d", v)
	}
}

func TestScheduler_RecoveryReSkipsDependents(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddEdge("a", "b")
	g.AddEdge("b", "c")

	var cCount atomic.Int64
	tasks := map[string]executor.Task{
		"a": executor.TaskFunc(func(ctx context.Context) error { return nil }),
		"b": executor.TaskFunc(func(ctx context.Context) error { return nil }),
		"c": executor.TaskFunc(func(ctx context.Context) error {
			cCount.Add(1)
			return nil
		}),
	}

	store := checkpoint.NewMemoryStore()

	// Previous run: a completed, b failed
	store.Save(t.Context(), &checkpoint.State{
		DAGID: "test-reskip",
		Tasks: map[string]checkpoint.TaskStatus{
			"a": checkpoint.Completed,
			"b": checkpoint.Failed,
			"c": checkpoint.Pending,
		},
		Errors: map[string]string{"b": "previous failure"},
	})

	cfg := newTestConfig("test-reskip")
	s, _ := scheduler.New(g, tasks, store, cfg)
	err := s.Run(t.Context())
	if err == nil {
		t.Fatal("expected error from prior failure")
	}

	if v := cCount.Load(); v != 0 {
		t.Errorf("c should be skipped (depends on failed b), got %d executions", v)
	}

	snap := s.Stats()
	if snap.TasksSkipped != 1 {
		t.Errorf("tasks skipped: got %d, want 1", snap.TasksSkipped)
	}
}

func TestScheduler_MissingTask(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")

	tasks := map[string]executor.Task{
		"a": executor.TaskFunc(func(ctx context.Context) error { return nil }),
	}

	cfg := newTestConfig("test-missing")
	_, err := scheduler.New(g, tasks, checkpoint.NewMemoryStore(), cfg)
	if err == nil {
		t.Fatal("expected ErrMissingTask")
	}
}

func TestScheduler_EmptyDAG(t *testing.T) {
	g := dag.New()
	tasks := map[string]executor.Task{}

	cfg := newTestConfig("test-empty")
	s, _ := scheduler.New(g, tasks, checkpoint.NewMemoryStore(), cfg)
	if err := s.Run(t.Context()); err != nil {
		t.Fatalf("empty DAG should succeed: %v", err)
	}
}

func TestScheduler_SingleNode(t *testing.T) {
	g := dag.New()
	g.AddNode("only")

	var ran bool
	tasks := map[string]executor.Task{
		"only": executor.TaskFunc(func(ctx context.Context) error {
			ran = true
			return nil
		}),
	}

	cfg := newTestConfig("test-single")
	s, _ := scheduler.New(g, tasks, checkpoint.NewMemoryStore(), cfg)
	if err := s.Run(t.Context()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if !ran {
		t.Error("single task should execute")
	}
}

func TestScheduler_AllTasksFail(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddEdge("a", "b")

	tasks := map[string]executor.Task{
		"a": executor.TaskFunc(func(ctx context.Context) error { return fmt.Errorf("a failed") }),
		"b": executor.TaskFunc(func(ctx context.Context) error { return nil }),
	}

	cfg := newTestConfig("test-all-fail")
	s, _ := scheduler.New(g, tasks, checkpoint.NewMemoryStore(), cfg)
	err := s.Run(t.Context())
	if err == nil {
		t.Fatal("expected error")
	}

	snap := s.Stats()
	if snap.TasksFailed != 1 {
		t.Errorf("failed: got %d, want 1", snap.TasksFailed)
	}
	if snap.TasksSkipped != 1 {
		t.Errorf("skipped: got %d, want 1", snap.TasksSkipped)
	}
	if snap.TasksExecuted != 0 {
		t.Errorf("executed: got %d, want 0", snap.TasksExecuted)
	}
}
