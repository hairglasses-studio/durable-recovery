package journal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDecisionLogProposeGatesOnLevel(t *testing.T) {
	log := NewDecisionLog(LevelObserve)
	d := AutonomousDecision{ID: "d1", Category: DecisionRestart, RequiredLevel: LevelAutoRecover}
	if log.Propose(d) {
		t.Fatal("expected propose to be denied at LevelObserve for a LevelAutoRecover decision")
	}

	log.SetLevel(LevelAutoRecover)
	if !log.Propose(d) {
		t.Fatal("expected propose to be allowed once level is raised to LevelAutoRecover")
	}
}

func TestDecisionLogEscalatesLowConfidence(t *testing.T) {
	log := NewDecisionLog(LevelFull)
	d := AutonomousDecision{ID: "d2", RequiredLevel: LevelObserve, Confidence: 0.2}
	if log.Propose(d) {
		t.Fatal("expected low-confidence decision to escalate rather than execute")
	}
}

func TestDecisionJournalAppendAndChain(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.jsonl")
	j, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("NewDecisionJournal: %v", err)
	}

	for i := 0; i < 5; i++ {
		j.Append(AutonomousDecision{ID: "d", Category: DecisionRestart, Executed: i%2 == 0})
	}
	if j.Len() != 5 {
		t.Fatalf("expected 5 entries, got %d", j.Len())
	}
	if brokenAt, err := j.VerifyChain(); err != nil {
		t.Fatalf("expected intact chain, broke at %d: %v", brokenAt, err)
	}

	// Reload from disk and re-verify: the persisted chain must still validate.
	j2, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("reload NewDecisionJournal: %v", err)
	}
	if j2.Len() != 5 {
		t.Fatalf("expected reload to see 5 entries, got %d", j2.Len())
	}
}

func TestDecisionJournalDetectsTampering(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.jsonl")
	j, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("NewDecisionJournal: %v", err)
	}
	j.Append(AutonomousDecision{ID: "d1", Executed: true})
	j.Append(AutonomousDecision{ID: "d2", Executed: false})

	// Tamper: overwrite the persisted journal with a single entry whose
	// hash was never derived from its content (simulating an out-of-band
	// edit that didn't recompute the chain).
	corrupted := []byte(`{"seq":1,"recorded_at":"2020-01-01T00:00:00Z","decision":{"id":"d1","ts":"0001-01-01T00:00:00Z","category":"","required_level":0,"actual_level":0,"executed":false},"prev_hash":"","hash":"deadbeef"}` + "\n")
	if err := os.WriteFile(path, corrupted, 0o644); err != nil {
		t.Fatalf("write corrupted journal: %v", err)
	}

	if _, err := NewDecisionJournal(path); err == nil {
		t.Fatal("expected NewDecisionJournal to detect a tampered/corrupted chain on load")
	}
}

func TestReplayAtLowerLevelDeniesPreviouslyExecuted(t *testing.T) {
	j, err := NewDecisionJournal("")
	if err != nil {
		t.Fatalf("NewDecisionJournal: %v", err)
	}
	log := NewDecisionLog(LevelFull)
	log.SetJournal(j)
	log.Propose(AutonomousDecision{ID: "d1", RequiredLevel: LevelAutoOptimize})

	observe := LevelObserve
	result := j.Replay(ReplayConfig{SimulatedLevel: &observe})
	if result.Count != 1 {
		t.Fatalf("expected 1 replayed entry, got %d", result.Count)
	}
	if result.ChangedCount != 1 {
		t.Fatalf("expected replay at LevelObserve to change the verdict, got %d changed", result.ChangedCount)
	}
}
