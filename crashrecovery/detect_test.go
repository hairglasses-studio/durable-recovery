package crashrecovery

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/hairglasses-studio/durable-recovery/store"
)

func writeSession(t *testing.T, stateDir, id string) {
	t.Helper()
	dir := filepath.Join(stateDir, "sessions")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := `{"pid":0,"sessionId":"` + id + `","cwd":` + strconv.Quote(t.TempDir()) +
		`,"startedAt":` + strconv.FormatInt(time.Now().UnixMilli(), 10) + `}`
	if err := os.WriteFile(filepath.Join(dir, id+".json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestDetectCrashReadsStateDirNotHome: with StateDir set, DetectCrash reads
// that directory and ignores $HOME/.claude.
func TestDetectCrashReadsStateDirNotHome(t *testing.T) {
	home := t.TempDir()
	writeSession(t, filepath.Join(home, ".claude"), "from-home-1")
	writeSession(t, filepath.Join(home, ".claude"), "from-home-2")
	t.Setenv("HOME", home)

	stateDir := t.TempDir()
	writeSession(t, stateDir, "from-state-dir")

	st := store.NewMemStore()
	orch := NewOrchestrator(NewDemoResumer(st), st)
	orch.StateDir = stateDir
	plan, err := orch.DetectCrash(context.Background(), time.Hour, 1)
	if err != nil {
		t.Fatalf("DetectCrash: %v", err)
	}
	if plan.TotalSessions != 1 || plan.DeadCount != 1 {
		t.Fatalf("expected the single StateDir session, got total=%d dead=%d", plan.TotalSessions, plan.DeadCount)
	}
	if plan.SessionsToResume[0].SessionID != "from-state-dir" {
		t.Fatalf("read the wrong directory: %+v", plan.SessionsToResume[0])
	}
}

// TestDetectCrashDefaultsToHomeClaudeDir pins the documented default.
func TestDetectCrashDefaultsToHomeClaudeDir(t *testing.T) {
	home := t.TempDir()
	writeSession(t, filepath.Join(home, ".claude"), "from-home-1")
	t.Setenv("HOME", home)

	st := store.NewMemStore()
	orch := NewOrchestrator(NewDemoResumer(st), st)
	plan, err := orch.DetectCrash(context.Background(), time.Hour, 1)
	if err != nil {
		t.Fatalf("DetectCrash: %v", err)
	}
	if plan.TotalSessions != 1 || plan.SessionsToResume[0].SessionID != "from-home-1" {
		t.Fatalf("default did not read HOME/.claude: %+v", plan)
	}
}
