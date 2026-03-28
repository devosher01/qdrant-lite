package checkpoint_test

import (
	"testing"
	"time"

	"qdrant-lite/pkg/checkpoint"
)

func TestMemoryStore_SaveLoad(t *testing.T) {
	store := checkpoint.NewMemoryStore()
	ctx := t.Context()

	state := &checkpoint.State{
		DAGID:     "dag1",
		Tasks:     map[string]checkpoint.TaskStatus{"a": checkpoint.Completed, "b": checkpoint.Pending},
		Errors:    map[string]string{},
		StartedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	if err := store.Save(ctx, state); err != nil {
		t.Fatalf("save: %v", err)
	}

	loaded, err := store.Load(ctx, "dag1")
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if loaded.Tasks["a"] != checkpoint.Completed {
		t.Errorf("task a: got %v, want Completed", loaded.Tasks["a"])
	}
	if loaded.Tasks["b"] != checkpoint.Pending {
		t.Errorf("task b: got %v, want Pending", loaded.Tasks["b"])
	}
}

func TestMemoryStore_LoadNotFound(t *testing.T) {
	store := checkpoint.NewMemoryStore()
	_, err := store.Load(t.Context(), "nonexistent")
	if err == nil {
		t.Fatal("expected ErrNotFound")
	}
}

func TestMemoryStore_SaveOverwrites(t *testing.T) {
	store := checkpoint.NewMemoryStore()
	ctx := t.Context()

	s1 := &checkpoint.State{
		DAGID:  "dag1",
		Tasks:  map[string]checkpoint.TaskStatus{"a": checkpoint.Pending},
		Errors: map[string]string{},
	}
	store.Save(ctx, s1)

	s2 := &checkpoint.State{
		DAGID:  "dag1",
		Tasks:  map[string]checkpoint.TaskStatus{"a": checkpoint.Completed},
		Errors: map[string]string{},
	}
	store.Save(ctx, s2)

	loaded, _ := store.Load(ctx, "dag1")
	if loaded.Tasks["a"] != checkpoint.Completed {
		t.Error("save should overwrite previous state")
	}
}

func TestMemoryStore_Isolation(t *testing.T) {
	store := checkpoint.NewMemoryStore()
	ctx := t.Context()

	state := &checkpoint.State{
		DAGID:  "dag1",
		Tasks:  map[string]checkpoint.TaskStatus{"a": checkpoint.Pending},
		Errors: map[string]string{},
	}
	store.Save(ctx, state)

	state.Tasks["a"] = checkpoint.Completed

	loaded, _ := store.Load(ctx, "dag1")
	if loaded.Tasks["a"] != checkpoint.Pending {
		t.Error("store should deep-copy state")
	}
}

func TestMemoryStore_LoadIsolation(t *testing.T) {
	store := checkpoint.NewMemoryStore()
	ctx := t.Context()

	state := &checkpoint.State{
		DAGID:  "dag1",
		Tasks:  map[string]checkpoint.TaskStatus{"a": checkpoint.Pending},
		Errors: map[string]string{},
	}
	store.Save(ctx, state)

	loaded, _ := store.Load(ctx, "dag1")
	loaded.Tasks["a"] = checkpoint.Completed

	loaded2, _ := store.Load(ctx, "dag1")
	if loaded2.Tasks["a"] != checkpoint.Pending {
		t.Error("load should return independent copy")
	}
}

func TestTaskStatus_String(t *testing.T) {
	tests := []struct {
		status checkpoint.TaskStatus
		want   string
	}{
		{checkpoint.Pending, "pending"},
		{checkpoint.Running, "running"},
		{checkpoint.Completed, "completed"},
		{checkpoint.Failed, "failed"},
		{checkpoint.Skipped, "skipped"},
		{checkpoint.TaskStatus(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.status.String(); got != tt.want {
			t.Errorf("TaskStatus(%d).String() = %q, want %q", tt.status, got, tt.want)
		}
	}
}
