package store

import (
	"context"
	"testing"
)

func TestMemStoreSessionCRUD(t *testing.T) {
	ctx := context.Background()
	st := NewMemStore()

	s := &Session{ID: "s1", RepoPath: "/tmp/repo", Status: StatusRunning}
	if err := st.SaveSession(ctx, s); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	got, err := st.GetSession(ctx, "s1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.RepoPath != "/tmp/repo" {
		t.Fatalf("unexpected repo path: %q", got.RepoPath)
	}

	if _, err := st.GetSession(ctx, "missing"); err != ErrSessionNotFound {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}

	if err := st.UpdateSessionStatus(ctx, "s1", StatusCompleted); err != nil {
		t.Fatalf("UpdateSessionStatus: %v", err)
	}
	got, _ = st.GetSession(ctx, "s1")
	if got.Status != StatusCompleted {
		t.Fatalf("expected status completed, got %s", got.Status)
	}

	list, err := st.ListSessions(ctx, ListOpts{RepoPath: "/tmp/repo"})
	if err != nil || len(list) != 1 {
		t.Fatalf("ListSessions: %v, %d results", err, len(list))
	}
}

func TestBuildInteractiveResumeCommand(t *testing.T) {
	cmd := BuildInteractiveResumeCommand(ProviderClaude, "/tmp/repo", "abc-123")
	if cmd == "" {
		t.Fatal("expected a non-empty resume command for claude")
	}
	if cmd2 := BuildInteractiveResumeCommand(ProviderA2A, "/tmp/repo", "abc-123"); cmd2 != "" {
		t.Fatalf("expected empty resume command for a2a (not locally resumable), got %q", cmd2)
	}
}
