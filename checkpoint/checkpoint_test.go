package checkpoint

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPhaseCheckpointWriteReadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	p := NewPhaseCheckpoint(filepath.Join(dir, "phase.json"))

	if got := p.ReadIterationPhase(); got != "idle" {
		t.Fatalf("expected idle before any write, got %q", got)
	}
	if err := p.WriteIterationPhase("planning"); err != nil {
		t.Fatalf("WriteIterationPhase: %v", err)
	}
	if got := p.ReadIterationPhase(); got != "planning" {
		t.Fatalf("expected planning, got %q", got)
	}

	for i := 1; i <= 3; i++ {
		got, err := p.IncrementCycleCounter()
		if err != nil {
			t.Fatalf("IncrementCycleCounter: %v", err)
		}
		if got != i {
			t.Fatalf("expected cycle %d, got %d", i, got)
		}
	}
}

func TestCostLedgerTotals(t *testing.T) {
	l := NewCostLedger()
	l.Record("s1", 1.5, "claude")
	l.Record("s1", 0.5, "claude")
	l.Record("s2", 3.0, "codex")

	if got := l.TotalForSession("s1"); got != 2.0 {
		t.Fatalf("expected s1 total 2.0, got %v", got)
	}
	if got := l.Total(); got != 5.0 {
		t.Fatalf("expected grand total 5.0, got %v", got)
	}
	if len(l.Entries("s1")) != 2 {
		t.Fatalf("expected 2 entries for s1, got %d", len(l.Entries("s1")))
	}
}

func TestPlanStaleLockFileRecoveryDetectsOldLock(t *testing.T) {
	repoPath := t.TempDir()
	stateDir := filepath.Join(repoPath, DefaultStateDirName, "sessions")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	lockPath := filepath.Join(stateDir, "s1.lock")
	if err := os.WriteFile(lockPath, []byte(`{"pid":999999999}`), 0o644); err != nil {
		t.Fatalf("write lock file: %v", err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(lockPath, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	plan, err := PlanStaleLockFileRecoveryWithOptions(repoPath, LockFileRecoveryOptions{
		MaxAge:   time.Hour,
		PIDAlive: func(int) bool { return false },
	})
	if err != nil {
		t.Fatalf("PlanStaleLockFileRecoveryWithOptions: %v", err)
	}
	if plan.CandidateCount != 1 {
		t.Fatalf("expected 1 stale candidate, got %d (skipped=%+v)", plan.CandidateCount, plan.Skipped)
	}
}

func TestResumeLedgerAppendAndLoad(t *testing.T) {
	dir := t.TempDir()
	rl := NewResumeLedger(filepath.Join(dir, "resume.ndjson"))

	if err := rl.Append(ResumeLedgerEntry{SessionID: "s1", Provider: "claude", Status: "running"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := rl.Append(ResumeLedgerEntry{SessionID: "s1", Provider: "claude", Status: "completed"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	entries, err := rl.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 compacted entry (last wins), got %d", len(entries))
	}
	if entries[0].Status != "completed" {
		t.Fatalf("expected last-write-wins status=completed, got %q", entries[0].Status)
	}
}
