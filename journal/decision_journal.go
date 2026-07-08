package journal

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// DecisionJournalEntry is one immutable, hash-chained record in a
// DecisionJournal. Sequence and PrevHash tie each entry to the one before
// it, so truncating, reordering, or editing a past entry breaks the chain
// and is detectable by VerifyChain — the tamper-evidence property.
type DecisionJournalEntry struct {
	Sequence   int                `json:"seq"`
	RecordedAt time.Time          `json:"recorded_at"`
	Decision   AutonomousDecision `json:"decision"`
	PrevHash   string             `json:"prev_hash"`
	Hash       string             `json:"hash"`
}

// DecisionJournal is an append-only, hash-chained log of
// DecisionJournalEntry records with optional JSONL persistence. Safe for
// concurrent use.
type DecisionJournal struct {
	mu       sync.Mutex
	entries  []DecisionJournalEntry
	path     string // optional; empty means in-memory only
	lastHash string
}

// NewDecisionJournal creates a journal that persists to path if non-empty.
// Existing entries on disk are loaded (and their hash chain verified) at
// construction time; a broken chain is reported via LoadError but does not
// panic — callers can decide how to react to detected tampering.
func NewDecisionJournal(path string) (*DecisionJournal, error) {
	j := &DecisionJournal{path: path}
	if err := j.load(); err != nil {
		return j, err
	}
	return j, nil
}

// Append records a decision as an immutable, hash-chained journal entry and
// returns the sequence number assigned to it.
func (j *DecisionJournal) Append(d AutonomousDecision) int {
	j.mu.Lock()
	defer j.mu.Unlock()

	seq := len(j.entries) + 1
	entry := DecisionJournalEntry{
		Sequence:   seq,
		RecordedAt: time.Now().UTC(),
		Decision:   d,
		PrevHash:   j.lastHash,
	}
	entry.Hash = hashEntry(entry)
	j.entries = append(j.entries, entry)
	j.lastHash = entry.Hash
	j.appendToFile(entry)
	return seq
}

// AttachOutcome sets the Outcome field on the most recent entry matching
// decisionID. Because entries are hash-chained, this does NOT mutate the
// stored entry in place (that would break the chain) — instead it appends
// a synthetic follow-up decision recording the outcome, keeping the journal
// append-only end to end.
func (j *DecisionJournal) AttachOutcome(decisionID string, outcome DecisionOutcome) {
	j.mu.Lock()
	var original *AutonomousDecision
	for i := len(j.entries) - 1; i >= 0; i-- {
		if j.entries[i].Decision.ID == decisionID {
			d := j.entries[i].Decision
			original = &d
			break
		}
	}
	j.mu.Unlock()
	if original == nil {
		return
	}
	follow := *original
	follow.Outcome = &outcome
	follow.Rationale = "outcome for " + decisionID
	j.Append(follow)
}

// Len returns the number of entries in the journal.
func (j *DecisionJournal) Len() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.entries)
}

// Recent returns the last n entries in chronological order. n <= 0 defaults
// to 20.
func (j *DecisionJournal) Recent(n int) []DecisionJournalEntry {
	if n <= 0 {
		n = 20
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	start := len(j.entries) - n
	if start < 0 {
		start = 0
	}
	out := make([]DecisionJournalEntry, len(j.entries)-start)
	copy(out, j.entries[start:])
	return out
}

// All returns a snapshot of every entry. Prefer Recent for large journals.
func (j *DecisionJournal) All() []DecisionJournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]DecisionJournalEntry, len(j.entries))
	copy(out, j.entries)
	return out
}

// Find returns the most recent entry for the given decision ID.
func (j *DecisionJournal) Find(decisionID string) (DecisionJournalEntry, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for i := len(j.entries) - 1; i >= 0; i-- {
		if j.entries[i].Decision.ID == decisionID {
			return j.entries[i], true
		}
	}
	return DecisionJournalEntry{}, false
}

// Stats is a summary breakdown of the journal contents.
type Stats struct {
	Total     int `json:"total"`
	Allowed   int `json:"allowed"`
	Denied    int `json:"denied"`
	Escalated int `json:"escalated"`
}

// Stats returns summary statistics about the journal.
func (j *DecisionJournal) Stats() Stats {
	j.mu.Lock()
	defer j.mu.Unlock()
	var s Stats
	for _, e := range j.entries {
		s.Total++
		if e.Decision.Executed {
			s.Allowed++
		} else {
			s.Denied++
		}
		if e.Decision.Escalation != nil {
			s.Escalated++
		}
	}
	return s
}

// VerifyChain recomputes every entry's hash from Sequence, RecordedAt,
// Decision, and PrevHash, and confirms it matches the stored Hash and that
// each entry's PrevHash matches the previous entry's Hash. Returns the index
// of the first broken link, or -1 if the chain is intact.
func (j *DecisionJournal) VerifyChain() (brokenAt int, err error) {
	j.mu.Lock()
	entries := make([]DecisionJournalEntry, len(j.entries))
	copy(entries, j.entries)
	j.mu.Unlock()

	prev := ""
	for i, e := range entries {
		if e.PrevHash != prev {
			return i, fmt.Errorf("entry %d: prev_hash mismatch (chain broken)", e.Sequence)
		}
		want := hashEntry(DecisionJournalEntry{Sequence: e.Sequence, RecordedAt: e.RecordedAt, Decision: e.Decision, PrevHash: e.PrevHash})
		if want != e.Hash {
			return i, fmt.Errorf("entry %d: hash mismatch (content tampered)", e.Sequence)
		}
		prev = e.Hash
	}
	return -1, nil
}

func hashEntry(e DecisionJournalEntry) string {
	// Hash over a canonical subset: sequence, recorded_at, prev_hash, and the
	// decision payload. Hash is deliberately excluded from its own input.
	payload := struct {
		Sequence   int                `json:"seq"`
		RecordedAt time.Time          `json:"recorded_at"`
		PrevHash   string             `json:"prev_hash"`
		Decision   AutonomousDecision `json:"decision"`
	}{e.Sequence, e.RecordedAt, e.PrevHash, e.Decision}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (j *DecisionJournal) appendToFile(entry DecisionJournalEntry) {
	if j.path == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(j.path), 0o755); err != nil {
		return
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return
	}
	f, err := os.OpenFile(j.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(raw, '\n'))
}

func (j *DecisionJournal) load() error {
	if j.path == "" {
		return nil
	}
	f, err := os.Open(j.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	var entries []DecisionJournalEntry
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var e DecisionJournalEntry
		if err := json.Unmarshal(line, &e); err == nil {
			entries = append(entries, e)
		}
	}
	sort.SliceStable(entries, func(i, k int) bool { return entries[i].Sequence < entries[k].Sequence })

	j.mu.Lock()
	j.entries = entries
	if len(entries) > 0 {
		j.lastHash = entries[len(entries)-1].Hash
	}
	j.mu.Unlock()

	if brokenAt, verr := j.VerifyChain(); verr != nil {
		return fmt.Errorf("decision journal: chain integrity check failed at entry index %d: %w", brokenAt, verr)
	}
	return nil
}
