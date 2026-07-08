package store

import (
	"context"
	"sort"
	"sync"
	"time"
)

// MemStore is a concurrency-safe in-memory Store implementation. It exists
// so the planners in this repo can be exercised and tested without a real
// database — production callers are expected to bring their own Store
// (e.g. backed by SQLite or Postgres).
type MemStore struct {
	mu          sync.RWMutex
	sessions    map[string]*Session
	recoveryOps map[string]*RecoveryOp
	actions     map[string]*RecoveryAction
}

// NewMemStore creates an empty in-memory store.
func NewMemStore() *MemStore {
	return &MemStore{
		sessions:    make(map[string]*Session),
		recoveryOps: make(map[string]*RecoveryOp),
		actions:     make(map[string]*RecoveryAction),
	}
}

func (m *MemStore) SaveSession(_ context.Context, s *Session) error {
	if s == nil || s.ID == "" {
		return &notFoundError{"session id is required"}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sessions[s.ID] = s
	return nil
}

func (m *MemStore) GetSession(_ context.Context, id string) (*Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sessions[id]
	if !ok {
		return nil, ErrSessionNotFound
	}
	return s, nil
}

func (m *MemStore) ListSessions(_ context.Context, opts ListOpts) ([]*Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		if opts.RepoPath != "" && s.RepoPath != opts.RepoPath {
			continue
		}
		if opts.RepoName != "" && s.RepoName != opts.RepoName {
			continue
		}
		if opts.Status != "" && s.Status != opts.Status {
			continue
		}
		if !opts.Since.IsZero() && s.LaunchedAt.Before(opts.Since) {
			continue
		}
		if !opts.Until.IsZero() && s.LaunchedAt.After(opts.Until) {
			continue
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (m *MemStore) UpdateSessionStatus(_ context.Context, id string, status SessionStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[id]
	if !ok {
		return ErrSessionNotFound
	}
	s.Lock()
	s.Status = status
	s.Unlock()
	return nil
}

func (m *MemStore) SaveRecoveryOp(_ context.Context, op *RecoveryOp) error {
	if op == nil || op.ID == "" {
		return &notFoundError{"recovery op id is required"}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recoveryOps[op.ID] = op
	return nil
}

func (m *MemStore) GetRecoveryOp(_ context.Context, id string) (*RecoveryOp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	op, ok := m.recoveryOps[id]
	if !ok {
		return nil, ErrRecoveryOpNotFound
	}
	return op, nil
}

func (m *MemStore) ListRecoveryOps(_ context.Context, filter RecoveryOpFilter) ([]*RecoveryOp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*RecoveryOp, 0, len(m.recoveryOps))
	for _, op := range m.recoveryOps {
		if filter.Status != "" && op.Status != filter.Status {
			continue
		}
		if !filter.Since.IsZero() && op.DetectedAt.Before(filter.Since) {
			continue
		}
		out = append(out, op)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DetectedAt.After(out[j].DetectedAt) })
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}

func (m *MemStore) SaveRecoveryAction(_ context.Context, action *RecoveryAction) error {
	if action == nil || action.ID == "" {
		return &notFoundError{"recovery action id is required"}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions[action.ID] = action
	return nil
}

func (m *MemStore) UpdateRecoveryActionStatus(_ context.Context, id string, status RecoveryActionStatus, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.actions[id]
	if !ok {
		return &notFoundError{"recovery action not found"}
	}
	a.Status = status
	a.ErrorMsg = errMsg
	now := time.Now().UTC()
	switch status {
	case ActionExecuting:
		a.StartedAt = &now
	case ActionSucceeded, ActionFailed, ActionSkipped:
		a.CompletedAt = &now
	}
	return nil
}
