package checkpoint

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// PhaseCheckpoint is a tiny durable scratchpad that records "where the loop
// last got to" (a free-form phase string) and a monotonic cycle counter, so
// a killed or network-dropped process can resume from the last known phase
// instead of restarting from scratch.
//
// It is intentionally file-backed rather than DB-backed: the whole point is
// that it must be readable by a boot-time shell script or a freshly launched
// process with no dependencies beyond the filesystem.
type PhaseCheckpoint struct {
	// Path is the scratchpad JSON file. Callers choose the location; there
	// is no implicit workspace-root discovery in this fork.
	Path string

	mu sync.Mutex
}

// NewPhaseCheckpoint returns a PhaseCheckpoint backed by path.
func NewPhaseCheckpoint(path string) *PhaseCheckpoint {
	return &PhaseCheckpoint{Path: path}
}

// WriteIterationPhase merges the phase + timestamp into the scratchpad file
// without disturbing other fields. Idempotent in effect — writing the same
// phase twice just refreshes the timestamp.
func (p *PhaseCheckpoint) WriteIterationPhase(phase string) error {
	return p.mutate(func(current map[string]any) error {
		current["current_iteration_phase"] = phase
		current["phase_updated_at"] = time.Now().UTC().Format(time.RFC3339)
		return nil
	})
}

// ReadIterationPhase returns the last-written phase, or "idle" if the
// scratchpad is missing or unreadable.
func (p *PhaseCheckpoint) ReadIterationPhase() string {
	sp := p.read()
	if v, ok := sp["current_iteration_phase"].(string); ok && v != "" {
		return v
	}
	return "idle"
}

// IncrementCycleCounter advances the cycle counter by 1 and returns the new
// value.
func (p *PhaseCheckpoint) IncrementCycleCounter() (int, error) {
	var newCount int
	err := p.mutate(func(current map[string]any) error {
		count := 0
		if v, ok := current["cycles_completed"].(float64); ok {
			count = int(v)
		}
		count++
		current["cycles_completed"] = count
		newCount = count
		return nil
	})
	return newCount, err
}

// read loads the scratchpad file, returning an empty map on any error
// (missing file, corrupt JSON, etc. are all treated as "no state yet").
func (p *PhaseCheckpoint) read() map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.readLocked()
}

func (p *PhaseCheckpoint) readLocked() map[string]any {
	out := map[string]any{}
	if p.Path == "" {
		return out
	}
	data, err := os.ReadFile(p.Path)
	if err != nil {
		return out
	}
	_ = json.Unmarshal(data, &out)
	if out == nil {
		out = map[string]any{}
	}
	return out
}

// mutate performs an atomic read-modify-write of the scratchpad file:
// temp-file-then-rename, guarded by an in-process mutex. It is safe for
// concurrent callers within one process; cross-process safety is left to
// the caller (e.g. a file lock) since this package does not assume one.
func (p *PhaseCheckpoint) mutate(fn func(map[string]any) error) error {
	if p.Path == "" {
		return fmt.Errorf("phase checkpoint: path is empty")
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	current := p.readLocked()
	if err := fn(current); err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(p.Path), 0o755); err != nil {
		return fmt.Errorf("phase checkpoint: mkdir: %w", err)
	}
	raw, err := json.MarshalIndent(current, "", "  ")
	if err != nil {
		return fmt.Errorf("phase checkpoint: marshal: %w", err)
	}
	tmp := p.Path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return fmt.Errorf("phase checkpoint: write: %w", err)
	}
	if err := os.Rename(tmp, p.Path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("phase checkpoint: rename: %w", err)
	}
	return nil
}
