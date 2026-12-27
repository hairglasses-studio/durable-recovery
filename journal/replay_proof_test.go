package journal

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// writeSampleJournal records a mix of allowed, denied and escalated
// decisions to a file and returns its path.
func writeSampleJournal(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.jsonl")
	j, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("NewDecisionJournal: %v", err)
	}
	log := NewDecisionLog(LevelAutoRecover)
	log.SetJournal(j)
	log.Propose(AutonomousDecision{ID: "a", Category: DecisionRestart, RequiredLevel: LevelAutoRecover})
	log.Propose(AutonomousDecision{ID: "b", Category: DecisionRestart, RequiredLevel: LevelFull})
	log.Propose(AutonomousDecision{ID: "c", Category: DecisionRestart, RequiredLevel: LevelObserve, Confidence: 0.3})
	log.Propose(AutonomousDecision{ID: "d", Category: DecisionRestart, RequiredLevel: LevelObserve, Confidence: 0.9})
	if j.Len() != 4 {
		t.Fatalf("expected 4 entries, got %d", j.Len())
	}
	return path
}

// TestReplayIsDeterministic replays a journal reloaded from disk several
// times under several configurations and requires identical results.
func TestReplayIsDeterministic(t *testing.T) {
	path := writeSampleJournal(t)
	j, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	observe, full := LevelObserve, LevelFull
	threshold := 0.95
	configs := []ReplayConfig{
		{},
		{SimulatedLevel: &observe},
		{SimulatedLevel: &full},
		{SimulatedLevel: &full, SimulatedThreshold: &threshold},
		{Limit: 2},
		{DecisionID: "c"},
	}
	for i, cfg := range configs {
		first := j.Replay(cfg)
		second := j.Replay(cfg)
		if !reflect.DeepEqual(first, second) {
			t.Errorf("config %d: two replays differ:\n%+v\n%+v", i, first, second)
		}
		if !first.DryRun {
			t.Errorf("config %d: replay must report DryRun", i)
		}
	}

	again, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("second reload: %v", err)
	}
	if !reflect.DeepEqual(j.Replay(ReplayConfig{SimulatedLevel: &observe}), again.Replay(ReplayConfig{SimulatedLevel: &observe})) {
		t.Error("two loads of the same file replay differently")
	}
}

// TestReplayDoesNotChangeJournal checks that a replay appends nothing and
// leaves the file bytes and the chain as they were.
func TestReplayDoesNotChangeJournal(t *testing.T) {
	path := writeSampleJournal(t)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	j, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	observe := LevelObserve
	j.Replay(ReplayConfig{SimulatedLevel: &observe})
	j.ReplayDiff(ReplayConfig{SimulatedLevel: &observe})
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Error("replay changed the journal file")
	}
	if j.Len() != 4 {
		t.Errorf("replay changed the entry count: %d", j.Len())
	}
}

func rewriteLine(t *testing.T, path string, index int, edit func(string) string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	lines[index] = edit(lines[index])
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestJournalDetectsEditedEntry changes one field of a middle entry and
// leaves its hash alone: loading must fail and name the entry.
func TestJournalDetectsEditedEntry(t *testing.T) {
	path := writeSampleJournal(t)
	rewriteLine(t, path, 1, func(l string) string {
		if !strings.Contains(l, `"executed":false`) {
			t.Fatalf("entry 2 should be a denied decision: %s", l)
		}
		return strings.Replace(l, `"executed":false`, `"executed":true`, 1)
	})
	_, err := NewDecisionJournal(path)
	if err == nil {
		t.Fatal("edited entry was not detected")
	}
	if !strings.Contains(err.Error(), "index 1") || !strings.Contains(err.Error(), "hash mismatch") {
		t.Errorf("error does not name entry index 1 and a hash mismatch: %v", err)
	}
}

// TestJournalDetectsRemovedMiddleEntry deletes a line between two others.
func TestJournalDetectsRemovedMiddleEntry(t *testing.T) {
	path := writeSampleJournal(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	kept := append([]string{lines[0]}, lines[2:]...)
	if err := os.WriteFile(path, []byte(strings.Join(kept, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewDecisionJournal(path); err == nil {
		t.Fatal("removed middle entry was not detected")
	}
}

// TestJournalDoesNotDetectTailTruncation records a limit: dropping the last
// entries leaves a shorter chain that still verifies.
func TestJournalDoesNotDetectTailTruncation(t *testing.T) {
	path := writeSampleJournal(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if err := os.WriteFile(path, []byte(strings.Join(lines[:2], "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	j, err := NewDecisionJournal(path)
	if err != nil {
		t.Fatalf("a truncated tail is expected to load cleanly, got: %v", err)
	}
	if j.Len() != 2 {
		t.Fatalf("expected 2 entries after truncation, got %d", j.Len())
	}
}
