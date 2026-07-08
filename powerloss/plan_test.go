package powerloss

import (
	"context"
	"testing"
	"time"

	"github.com/hairglasses-studio/durable-recovery/store"
)

func TestPlanPowerLossResumeResumesInterruptedSession(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemStore()
	repoPath := t.TempDir()

	sess := &store.Session{
		ID:                "s1",
		Provider:          store.ProviderClaude,
		ProviderSessionID: "claude-abc",
		RepoPath:          repoPath,
		Status:            store.StatusInterrupted,
		LaunchedAt:        time.Now().Add(-time.Hour),
		LastActivity:      time.Now().Add(-5 * time.Minute),
	}
	if err := st.SaveSession(ctx, sess); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	plan, err := PlanPowerLossResume(ctx, ResumeOptions{RepoPath: repoPath, Store: st})
	if err != nil {
		t.Fatalf("PlanPowerLossResume: %v", err)
	}
	if len(plan.Actions) != 1 {
		t.Fatalf("expected 1 action, got %d", len(plan.Actions))
	}
	if plan.Actions[0].Decision != DecisionResume {
		t.Fatalf("expected decision=resume, got %s (reason=%q)", plan.Actions[0].Decision, plan.Actions[0].Reason)
	}
}

func TestPlanPowerLossResumeRejectsStaleSession(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemStore()
	repoPath := t.TempDir()

	sess := &store.Session{
		ID:                "s1",
		Provider:          store.ProviderClaude,
		ProviderSessionID: "claude-abc",
		RepoPath:          repoPath,
		Status:            store.StatusInterrupted,
		LaunchedAt:        time.Now().Add(-72 * time.Hour),
		LastActivity:      time.Now().Add(-72 * time.Hour),
	}
	if err := st.SaveSession(ctx, sess); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	plan, err := PlanPowerLossResume(ctx, ResumeOptions{RepoPath: repoPath, Store: st, MaxSessionAge: 24 * time.Hour})
	if err != nil {
		t.Fatalf("PlanPowerLossResume: %v", err)
	}
	if len(plan.Actions) != 1 || plan.Actions[0].Decision != DecisionReject {
		t.Fatalf("expected a single rejected action for a stale session, got %+v", plan.Actions)
	}
}

func TestExecutePowerLossResumeHeadless(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemStore()
	repoPath := t.TempDir()

	sess := &store.Session{
		ID:                "s1",
		Provider:          store.ProviderClaude,
		ProviderSessionID: "claude-abc",
		RepoPath:          repoPath,
		Status:            store.StatusInterrupted,
		LaunchedAt:        time.Now().Add(-time.Minute),
		LastActivity:      time.Now().Add(-time.Minute),
	}
	if err := st.SaveSession(ctx, sess); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	result, err := ExecutePowerLossResume(ctx, ExecuteOptions{
		PlanOptions: PlanOptions{ResumeOptions: ResumeOptions{RepoPath: repoPath, Store: st}},
		Terminal:    TerminalHeadless,
	})
	if err != nil {
		t.Fatalf("ExecutePowerLossResume: %v", err)
	}
	if len(result.ResumedSessions) != 1 {
		t.Fatalf("expected 1 resumed session, got %d", len(result.ResumedSessions))
	}
	if len(result.LaunchedWindows) != 1 {
		t.Fatalf("expected 1 launched window, got %d", len(result.LaunchedWindows))
	}
}
