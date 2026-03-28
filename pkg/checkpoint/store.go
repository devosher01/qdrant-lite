package checkpoint

import (
	"context"
	"errors"
)

var ErrNotFound = errors.New("checkpoint not found")

type Store interface {
	Save(ctx context.Context, state *State) error
	Load(ctx context.Context, dagID string) (*State, error)
}
