package checkpoint

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hairglasses-studio/durable-recovery/store"
)

// ResumeLedgerVersion is the schema version stamped into every ledger record.
// Bump only on incompatible field changes.
const ResumeLedgerVersion = 1

// resumeLedgerMaxField bounds free-text fields so a single JSON record stays
// well under PIPE_BUF (4096 bytes). POSIX guarantees O_APPEND writes below
// PIPE_BUF are atomic, which is what lets concurrent writers append to the
// shared ledger without a cross-process lock.
const resumeLedgerMaxField = 200

// ResumeLedgerEntry is one append-only record in the provider-agnostic
// session resume ledger. It is plain-text NDJSON so a boot-time shell script
// can replay it without a DB driver. Records are keyed by SessionID; on
// replay the most recent record per SessionID wins.
type ResumeLedgerEntry struct {
	Version           int       `json:"v"`
	SessionID         string    `json:"session_id"`
	Provider          string    `json:"provider"`
	ProviderSessionID string    `json:"provider_session_id,omitempty"`
	CWD               string    `json:"cwd,omitempty"`
	Repo              string    `json:"repo,omitempty"`
	Model             string    `json:"model,omitempty"`
	PromptExcerpt     string    `json:"prompt_excerpt,omitempty"`
	PID               int       `json:"pid,omitempty"`
	LaunchedAt        time.Time `json:"launched_at,omitempty"`
	UpdatedAt         time.Time `json:"updated_at"`
	Status            string    `json:"status"`
	ResumeCmd         string    `json:"resume_cmd,omitempty"`
}

// ResumeLedger is an append-only NDJSON file plus the in-process
// change-detection state needed to avoid writing a new record every time
// nothing meaningful has changed about a session.
type ResumeLedger struct {
	// Path is the NDJSON ledger file. Callers choose the location.
	Path string

	mu   sync.Mutex
	sigs map[string]string
}

// NewResumeLedger returns a ResumeLedger backed by path.
func NewResumeLedger(path string) *ResumeLedger {
	return &ResumeLedger{Path: path, sigs: make(map[string]string)}
}

// Append appends a single NDJSON record to the ledger. Best-effort atomic
// for records under PIPE_BUF via O_APPEND. UpdatedAt defaults to now when
// unset.
func (rl *ResumeLedger) Append(entry ResumeLedgerEntry) error {
	if strings.TrimSpace(entry.SessionID) == "" {
		return fmt.Errorf("resume ledger: empty session_id")
	}
	if entry.Version == 0 {
		entry.Version = ResumeLedgerVersion
	}
	if entry.UpdatedAt.IsZero() {
		entry.UpdatedAt = time.Now().UTC()
	}
	entry.PromptExcerpt = truncateLedgerField(entry.PromptExcerpt)

	if rl.Path == "" {
		return fmt.Errorf("resume ledger: path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(rl.Path), 0o755); err != nil {
		return fmt.Errorf("resume ledger: mkdir: %w", err)
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("resume ledger: marshal: %w", err)
	}
	line = append(line, '\n')

	f, err := os.OpenFile(rl.Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("resume ledger: open: %w", err)
	}
	defer f.Close()
	if _, err := f.Write(line); err != nil {
		return fmt.Errorf("resume ledger: write: %w", err)
	}
	return nil
}

// Load reads the ledger and returns the compacted set of entries (last
// record per session_id wins), sorted most-recently-updated first.
// Unparseable lines are skipped so a torn write from a crash never breaks
// replay.
func (rl *ResumeLedger) Load() ([]ResumeLedgerEntry, error) {
	f, err := os.Open(rl.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	latest := map[string]ResumeLedgerEntry{}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" {
			continue
		}
		var entry ResumeLedgerEntry
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			continue
		}
		if strings.TrimSpace(entry.SessionID) == "" {
			continue
		}
		latest[entry.SessionID] = entry
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	out := make([]ResumeLedgerEntry, 0, len(latest))
	for _, e := range latest {
		out = append(out, e)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
	return out, nil
}

// RecordSessionResume appends a ledger entry for s whenever its
// resume-relevant signature (status + provider session id) changes since
// the last append. This guarantees the provider session id lands in the
// ledger as soon as it's captured — surviving a later crash — while keeping
// the file bounded to a handful of records per session. Best-effort:
// failures are logged, never raised.
func (rl *ResumeLedger) RecordSessionResume(s *store.Session) {
	snap := s.Clone()
	if snap == nil {
		return
	}
	entry, sig, ok := buildResumeEntryFromSession(snap)
	if !ok {
		return
	}

	rl.mu.Lock()
	if rl.sigs[entry.SessionID] == sig {
		rl.mu.Unlock()
		return
	}
	rl.sigs[entry.SessionID] = sig
	rl.mu.Unlock()

	if err := rl.Append(entry); err != nil {
		slog.Warn("resume ledger append failed", "session_id", entry.SessionID, "err", err)
	}
}

func buildResumeEntryFromSession(snap *store.Session) (ResumeLedgerEntry, string, bool) {
	if snap == nil {
		return ResumeLedgerEntry{}, "", false
	}
	provider := store.NormalizeProvider(snap.Provider)
	repoPath := strings.TrimSpace(snap.RepoPath)
	if snap.ID == "" || provider == "" || repoPath == "" {
		return ResumeLedgerEntry{}, "", false
	}

	status := strings.ToLower(strings.TrimSpace(string(snap.Status)))
	if status == "" {
		status = string(store.StatusRunning)
	}

	entry := ResumeLedgerEntry{
		Version:           ResumeLedgerVersion,
		SessionID:         snap.ID,
		Provider:          string(provider),
		ProviderSessionID: strings.TrimSpace(snap.ProviderSessionID),
		CWD:               repoPath,
		Repo:              resumeLedgerRepoName(snap),
		Model:             strings.TrimSpace(snap.Model),
		PromptExcerpt:     truncateLedgerField(firstLine(snap.Prompt)),
		PID:               snap.Pid,
		LaunchedAt:        snap.LaunchedAt.UTC(),
		UpdatedAt:         time.Now().UTC(),
		Status:            status,
	}
	if entry.ProviderSessionID != "" {
		entry.ResumeCmd = store.BuildInteractiveResumeCommand(provider, repoPath, entry.ProviderSessionID)
	}

	sig := strings.Join([]string{entry.Provider, entry.Status, entry.ProviderSessionID}, "|")
	return entry, sig, true
}

func resumeLedgerRepoName(snap *store.Session) string {
	if name := strings.TrimSpace(snap.RepoName); name != "" {
		return name
	}
	if repo := strings.TrimSpace(snap.RepoPath); repo != "" {
		return filepath.Base(repo)
	}
	return ""
}

func truncateLedgerField(value string) string {
	value = strings.TrimSpace(value)
	if len(value) <= resumeLedgerMaxField {
		return value
	}
	return strings.TrimSpace(value[:resumeLedgerMaxField])
}

func firstLine(s string) string {
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		return s[:idx]
	}
	return s
}
