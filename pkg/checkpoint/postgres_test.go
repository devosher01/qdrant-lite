package checkpoint_test

import (
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"qdrant-lite/pkg/checkpoint"
)

func TestPostgresStore(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test")
	}

	dsn := os.Getenv("QDRANT_LITE_TEST_DSN")
	if dsn == "" {
		t.Skip("QDRANT_LITE_TEST_DSN not set")
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	store := checkpoint.NewPostgresStore(db)
	if err := store.CreateTable(t.Context()); err != nil {
		t.Fatalf("create table: %v", err)
	}

	ctx := t.Context()

	state := &checkpoint.State{
		DAGID:     "pg-test",
		Tasks:     map[string]checkpoint.TaskStatus{"a": checkpoint.Completed},
		Errors:    map[string]string{},
		StartedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	if err := store.Save(ctx, state); err != nil {
		t.Fatalf("save: %v", err)
	}

	loaded, err := store.Load(ctx, "pg-test")
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if loaded.Tasks["a"] != checkpoint.Completed {
		t.Errorf("task a: got %v, want Completed", loaded.Tasks["a"])
	}

	_, err = store.Load(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected ErrNotFound for nonexistent DAG")
	}
}
