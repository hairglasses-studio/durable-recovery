package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// shimDir returns a directory of fake sh, claude, git and kitty programs.
// Each one appends its argv to the returned marker file instead of doing
// anything, so a test can tell whether the demo started any of them.
func shimDir(t *testing.T) (dir, marker string) {
	t.Helper()
	dir = t.TempDir()
	marker = filepath.Join(t.TempDir(), "started.log")
	body := "#!/bin/sh\necho \"$0 $*\" >> '" + marker + "'\n"
	for _, name := range []string{"sh", "bash", "claude", "codex", "gemini", "git", "kitty"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir, marker
}

func startedPrograms(t *testing.T, marker string, wait time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		data, err := os.ReadFile(marker)
		if err == nil && len(data) > 0 {
			return string(data)
		}
		if time.Now().After(deadline) {
			return ""
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDefaultDemoStartsNoExternalProgram runs the quickstart path with only
// fake programs on PATH and a fake HOME that holds a session file. The demo
// must start none of the programs and must not read the fake HOME.
func TestDefaultDemoStartsNoExternalProgram(t *testing.T) {
	shims, marker := shimDir(t)
	home := t.TempDir()
	sessions := filepath.Join(home, ".claude", "sessions")
	if err := os.MkdirAll(sessions, 0o755); err != nil {
		t.Fatal(err)
	}
	decoy := `{"pid":0,"sessionId":"decoy-from-home","cwd":"` + home + `","startedAt":` + "9999999999999" + `}`
	for _, name := range []string{"decoy1.json", "decoy2.json"} {
		if err := os.WriteFile(filepath.Join(sessions, name), []byte(decoy), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", shims)
	t.Setenv("HOME", home)

	var out bytes.Buffer
	if err := run(context.Background(), &out, false); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}

	if got := startedPrograms(t, marker, 500*time.Millisecond); got != "" {
		t.Fatalf("default demo started external programs:\n%s", got)
	}
	text := out.String()
	for _, want := range []string{
		"mode: dry run",
		"[not started] would run",
		"'claude' '--resume' 'claude-session-abc123'",
		"executed: 1 resumed session(s), 1 recorded window(s)",
		"journal integrity check passed",
		"crash detection: severity=minor dead=1 alive=0",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("output lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "decoy-from-home") {
		t.Errorf("demo read the HOME session file:\n%s", text)
	}
}

// TestDefaultDemoWritesOnlyUnderPrintedDir checks that the work dir named in
// the output is the only place the demo writes, and that it is gone on exit.
func TestDefaultDemoWritesOnlyUnderPrintedDir(t *testing.T) {
	shims, _ := shimDir(t)
	tmp := t.TempDir()
	home := t.TempDir()
	t.Setenv("PATH", shims)
	t.Setenv("HOME", home)
	t.Setenv("TMPDIR", tmp)

	var out bytes.Buffer
	if err := run(context.Background(), &out, false); err != nil {
		t.Fatalf("run: %v", err)
	}
	var printed string
	for _, line := range strings.Split(out.String(), "\n") {
		if rest, ok := strings.CutPrefix(line, "work dir (removed on exit): "); ok {
			printed = rest
		}
	}
	if printed == "" || filepath.Dir(printed) != tmp {
		t.Fatalf("work dir line missing or outside TMPDIR %q: %q", tmp, printed)
	}
	if _, err := os.Stat(printed); !os.IsNotExist(err) {
		t.Errorf("work dir still exists after run: %v", err)
	}
	if entries, _ := os.ReadDir(home); len(entries) != 0 {
		t.Errorf("demo wrote into HOME: %v", entries)
	}
}

// TestLiveFlagStartsResumeCommand is the control: with live set, the demo
// does start the resume command, so the no-start test above can fail.
func TestLiveFlagStartsResumeCommand(t *testing.T) {
	shims, marker := shimDir(t)
	t.Setenv("PATH", shims)
	t.Setenv("HOME", t.TempDir())

	var out bytes.Buffer
	if err := run(context.Background(), &out, true); err != nil {
		t.Fatalf("run: %v", err)
	}
	got := startedPrograms(t, marker, 5*time.Second)
	if !strings.Contains(got, "'claude' '--resume' 'claude-session-abc123'") {
		t.Fatalf("live demo did not start the resume command, marker: %q", got)
	}
}
