package executor_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"qdrant-lite/pkg/executor"
)

func TestPool_ExecutesTasks(t *testing.T) {
	var count atomic.Int64
	task := executor.TaskFunc(func(ctx context.Context) error {
		count.Add(1)
		return nil
	})

	pool := executor.NewPool(t.Context(), 2)
	pool.Submit("a", task)
	pool.Submit("b", task)
	pool.Submit("c", task)
	pool.Close()

	for range pool.Results() {
	}
	if v := count.Load(); v != 3 {
		t.Fatalf("expected 3 executions, got %d", v)
	}
}

func TestPool_ReturnsResults(t *testing.T) {
	pool := executor.NewPool(t.Context(), 2)

	pool.Submit("ok", executor.TaskFunc(func(ctx context.Context) error {
		return nil
	}))
	pool.Submit("fail", executor.TaskFunc(func(ctx context.Context) error {
		return fmt.Errorf("boom")
	}))
	pool.Close()

	results := make(map[string]error)
	for r := range pool.Results() {
		results[r.ID] = r.Err
	}

	if results["ok"] != nil {
		t.Errorf("ok task: %v", results["ok"])
	}
	if results["fail"] == nil {
		t.Error("fail task should have error")
	}
}

func TestPool_Backpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		pool := executor.NewPool(ctx, 1)

		blocked := make(chan struct{})
		release := make(chan struct{})

		pool.Submit("blocker", executor.TaskFunc(func(ctx context.Context) error {
			close(blocked)
			<-release
			return nil
		}))

		<-blocked

		done := make(chan struct{})
		go func() {
			// 1 worker busy + channel buffer of 1 = 2 slots.
			// Third submit must block.
			pool.Submit("fill-buffer", executor.TaskFunc(func(ctx context.Context) error { return nil }))
			pool.Submit("blocked", executor.TaskFunc(func(ctx context.Context) error { return nil }))
			close(done)
		}()

		synctest.Wait()

		select {
		case <-done:
			t.Fatal("submit should block when pool is full")
		default:
		}

		close(release)
		pool.Close()
		for range pool.Results() {
		}
	})
}

func TestPool_ContextCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		pool := executor.NewPool(ctx, 1)

		started := make(chan struct{})
		pool.Submit("task", executor.TaskFunc(func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}))

		<-started
		cancel()

		pool.Close()
		for r := range pool.Results() {
			if r.Err == nil {
				t.Error("expected cancellation error")
			}
		}
	})
}

func TestPool_SubmitAfterClose(t *testing.T) {
	pool := executor.NewPool(t.Context(), 1)
	pool.Close()

	err := pool.Submit("late", executor.TaskFunc(func(ctx context.Context) error { return nil }))
	if err == nil {
		t.Fatal("expected error on submit after close")
	}
}

func TestPool_PanicRecovery(t *testing.T) {
	pool := executor.NewPool(t.Context(), 1)

	pool.Submit("panic", executor.TaskFunc(func(ctx context.Context) error {
		panic("task exploded")
	}))
	pool.Submit("after", executor.TaskFunc(func(ctx context.Context) error {
		return nil
	}))
	pool.Close()

	results := make(map[string]error)
	for r := range pool.Results() {
		results[r.ID] = r.Err
	}

	if results["panic"] == nil {
		t.Error("panicking task should return error")
	}
	if results["after"] != nil {
		t.Errorf("task after panic should succeed: %v", results["after"])
	}
}

func TestPool_DoubleClose(t *testing.T) {
	pool := executor.NewPool(t.Context(), 1)
	pool.Close()
	pool.Close() // must not panic
}

func BenchmarkPool_Throughput(b *testing.B) {
	noop := executor.TaskFunc(func(ctx context.Context) error { return nil })

	for b.Loop() {
		pool := executor.NewPool(context.Background(), 4)
		for i := range 100 {
			pool.Submit(fmt.Sprintf("t%d", i), noop)
		}
		pool.Close()
		for range pool.Results() {
		}
	}
}
