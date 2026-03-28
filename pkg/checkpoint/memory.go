package checkpoint

import (
	"context"
	"fmt"
	"maps"
	"sync"
)

type MemoryStore struct {
	mu    sync.RWMutex
	store map[string]*State
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		store: make(map[string]*State),
	}
}

func (m *MemoryStore) Save(ctx context.Context, state *State) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.store[state.DAGID] = cloneState(state)
	return nil
}

func (m *MemoryStore) Load(ctx context.Context, dagID string) (*State, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.store[dagID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, dagID)
	}
	return cloneState(s), nil
}

func cloneState(s *State) *State {
	return &State{
		DAGID:     s.DAGID,
		Tasks:     maps.Clone(s.Tasks),
		Errors:    maps.Clone(s.Errors),
		StartedAt: s.StartedAt,
		UpdatedAt: s.UpdatedAt,
	}
}
