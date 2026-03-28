package checkpoint

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type PostgresStore struct {
	db *sql.DB
}

func NewPostgresStore(db *sql.DB) *PostgresStore {
	return &PostgresStore{db: db}
}

func (p *PostgresStore) CreateTable(ctx context.Context) error {
	_, err := p.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS checkpoints (
			dag_id TEXT PRIMARY KEY,
			state JSONB NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	return err
}

func (p *PostgresStore) Save(ctx context.Context, state *State) error {
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	_, err = p.db.ExecContext(ctx, `
		INSERT INTO checkpoints (dag_id, state, updated_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (dag_id) DO UPDATE SET state = $2, updated_at = $3
	`, state.DAGID, data, time.Now())
	return err
}

func (p *PostgresStore) Load(ctx context.Context, dagID string) (*State, error) {
	var data []byte
	err := p.db.QueryRowContext(ctx, `
		SELECT state FROM checkpoints WHERE dag_id = $1
	`, dagID).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, dagID)
	}
	if err != nil {
		return nil, err
	}

	var state State
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("unmarshal state: %w", err)
	}
	return &state, nil
}
