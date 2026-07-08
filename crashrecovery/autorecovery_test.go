package crashrecovery

import (
	"context"
	"testing"

	"github.com/hairglasses-studio/durable-recovery/journal"
	"github.com/hairglasses-studio/durable-recovery/store"
)

func TestAutoRecoveryRestartsOnTransientError(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemStore()
	resumer := NewDemoResumer(st)
	log := journal.NewDecisionLog(journal.LevelAutoRecover)
	j, err := journal.NewDecisionJournal("")
	if err != nil {
		t.Fatalf("NewDecisionJournal: %v", err)
	}
	log.SetJournal(j)
	hitl := NewHITLTracker()

	ar := NewAutoRecovery(resumer, log, hitl, DefaultAutoRecoveryConfig())
	sess := &store.Session{ID: "s1", Provider: store.ProviderClaude, RepoPath: "/tmp/repo", Error: "connection reset by peer"}

	newSess := ar.HandleSessionError(ctx, sess)
	if newSess == nil {
		t.Fatal("expected auto-recovery to relaunch on a transient error")
	}
	if len(hitl.Events()) != 1 {
		t.Fatalf("expected 1 HITL notification, got %d", len(hitl.Events()))
	}
	// The journal is append-only: Propose writes one entry, and recording
	// the outcome appends a second (rather than mutating the first, which
	// would break the hash chain).
	if j.Len() != 2 {
		t.Fatalf("expected 2 journal entries (propose + outcome), got %d", j.Len())
	}
}

func TestAutoRecoverySkipsNonTransientError(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemStore()
	resumer := NewDemoResumer(st)
	log := journal.NewDecisionLog(journal.LevelAutoRecover)
	ar := NewAutoRecovery(resumer, log, nil, DefaultAutoRecoveryConfig())

	sess := &store.Session{ID: "s1", Provider: store.ProviderClaude, RepoPath: "/tmp/repo", Error: "quota exhausted"}
	if got := ar.HandleSessionError(ctx, sess); got != nil {
		t.Fatalf("expected no auto-recovery for a non-transient error, got %+v", got)
	}
}

func TestOrchestratorDetectCrashNoClaudeState(t *testing.T) {
	st := store.NewMemStore()
	resumer := NewDemoResumer(st)
	orch := NewOrchestrator(resumer, st)

	plan, err := orch.DetectCrash(context.Background(), 0, 1)
	if err != nil {
		t.Fatalf("DetectCrash: %v", err)
	}
	if plan.Severity == "" {
		t.Fatal("expected a severity to always be set")
	}
}
