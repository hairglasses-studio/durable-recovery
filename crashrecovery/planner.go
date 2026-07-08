// Session-graph reconstruction from persisted state, plus periodic
// lightweight checkpointing of manager state so CrashRecoveryPlanner has
// something fresh to rebuild from after a restart.
//
// CrashRecoveryPlanner is a pure-file-read companion to Orchestrator: it
// never touches a live process or the network, only .json snapshot files
// and a journal.jsonl tail.
package crashrecovery

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/hairglasses-studio/durable-recovery/store"
)

// SessionGraphNode represents a session (or its last-known shadow) in the
// recovered dependency graph.
type SessionGraphNode struct {
	SessionID    string              `json:"session_id"`
	Provider     store.Provider      `json:"provider"`
	RepoPath     string              `json:"repo_path"`
	RepoName     string              `json:"repo_name"`
	Status       store.SessionStatus `json:"status"`
	SnapshotAge  time.Duration       `json:"snapshot_age,omitempty"`
	SnapshotPath string              `json:"snapshot_path,omitempty"`
	Prompt       string              `json:"prompt,omitempty"`
}

// SessionGraph is a flattened set of recovered sessions.
type SessionGraph struct {
	Nodes      []SessionGraphNode `json:"nodes"`
	RebuiltAt  time.Time          `json:"rebuilt_at"`
	SourceDir  string             `json:"source_dir"`
	JournalHit bool               `json:"journal_hit"`
}

// PlannerConfig controls planner behavior.
type PlannerConfig struct {
	// ActiveStateDir is scanned for active-state JSON snapshot files.
	ActiveStateDir string
	// JournalPath is a JSONL tail of {session_id, provider, repo_path,
	// repo_name, status, prompt, ts} records used to augment/override
	// stale active-state snapshots with fresher info.
	JournalPath string
	// MaxJournalLines bounds how much of the journal tail is read.
	MaxJournalLines int
	// MaxSnapshotAge discards snapshots/journal entries older than this.
	MaxSnapshotAge time.Duration
}

// DefaultPlannerConfig returns sensible defaults relative to repoPath, using
// stateDirName (e.g. ".durable-recovery") as the state directory.
func DefaultPlannerConfig(repoPath, stateDirName string) PlannerConfig {
	if stateDirName == "" {
		stateDirName = "state"
	}
	dir := filepath.Join(repoPath, stateDirName)
	return PlannerConfig{
		ActiveStateDir:  dir,
		JournalPath:     filepath.Join(dir, "recovery_journal.jsonl"),
		MaxJournalLines: 500,
		MaxSnapshotAge:  72 * time.Hour,
	}
}

// Planner rebuilds a session dependency graph from on-disk state after a
// crash, without performing any network I/O or process interaction.
type Planner struct {
	mu  sync.Mutex
	cfg PlannerConfig
}

// NewPlanner creates a planner with the given config.
func NewPlanner(cfg PlannerConfig) *Planner {
	return &Planner{cfg: cfg}
}

// RebuildGraph reads active-state files and the journal to construct a
// session graph. ctx is only used for deadline propagation; all I/O is
// local.
func (p *Planner) RebuildGraph(_ context.Context, now time.Time) (*SessionGraph, error) {
	p.mu.Lock()
	cfg := p.cfg
	p.mu.Unlock()

	graph := &SessionGraph{RebuiltAt: now, SourceDir: cfg.ActiveStateDir}

	nodes, err := p.loadActiveStateNodes(cfg.ActiveStateDir, now, cfg.MaxSnapshotAge)
	if err != nil {
		slog.Warn("crash_recovery_planner: active state load error", "err", err)
	}
	nodeMap := make(map[string]*SessionGraphNode, len(nodes))
	for i := range nodes {
		nodeMap[nodes[i].SessionID] = &nodes[i]
	}

	journalNodes, hit := p.loadJournalNodes(cfg.JournalPath, cfg.MaxJournalLines, now, cfg.MaxSnapshotAge)
	graph.JournalHit = hit
	for _, jn := range journalNodes {
		if existing, ok := nodeMap[jn.SessionID]; ok {
			if jn.SnapshotAge < existing.SnapshotAge {
				jn := jn
				nodeMap[jn.SessionID] = &jn
			}
		} else {
			jn := jn
			nodeMap[jn.SessionID] = &jn
		}
	}

	for _, n := range nodeMap {
		graph.Nodes = append(graph.Nodes, *n)
	}
	sort.Slice(graph.Nodes, func(i, j int) bool { return graph.Nodes[i].SessionID < graph.Nodes[j].SessionID })
	return graph, nil
}

func (p *Planner) loadActiveStateNodes(dir string, now time.Time, maxAge time.Duration) ([]SessionGraphNode, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var nodes []SessionGraphNode
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			continue
		}
		id, _ := raw["id"].(string)
		if id == "" {
			continue
		}
		fi, _ := e.Info()
		var snapshotAge time.Duration
		if fi != nil {
			snapshotAge = now.Sub(fi.ModTime())
		}
		if maxAge > 0 && snapshotAge > maxAge {
			continue
		}
		provider, _ := raw["provider"].(string)
		repoPath, _ := raw["repo_path"].(string)
		repoName, _ := raw["repo_name"].(string)
		status, _ := raw["status"].(string)
		prompt, _ := raw["prompt"].(string)
		nodes = append(nodes, SessionGraphNode{
			SessionID:    id,
			Provider:     store.Provider(provider),
			RepoPath:     repoPath,
			RepoName:     repoName,
			Status:       store.SessionStatus(status),
			SnapshotAge:  snapshotAge,
			SnapshotPath: path,
			Prompt:       prompt,
		})
	}
	return nodes, nil
}

type journalGraphEntry struct {
	SessionID string  `json:"session_id"`
	Provider  string  `json:"provider"`
	RepoPath  string  `json:"repo_path"`
	RepoName  string  `json:"repo_name"`
	Status    string  `json:"status"`
	Prompt    string  `json:"prompt"`
	TS        float64 `json:"ts"`
}

func (p *Planner) loadJournalNodes(path string, maxLines int, now time.Time, maxAge time.Duration) ([]SessionGraphNode, bool) {
	lines, err := readLastLines(path, maxLines)
	if err != nil || len(lines) == 0 {
		return nil, false
	}
	seen := make(map[string]SessionGraphNode)
	for _, line := range lines {
		var entry journalGraphEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry.SessionID == "" {
			continue
		}
		var snapshotAge time.Duration
		if entry.TS > 0 {
			t := time.UnixMilli(int64(entry.TS))
			snapshotAge = now.Sub(t)
		}
		if maxAge > 0 && snapshotAge > maxAge {
			continue
		}
		seen[entry.SessionID] = SessionGraphNode{
			SessionID:   entry.SessionID,
			Provider:    store.Provider(entry.Provider),
			RepoPath:    entry.RepoPath,
			RepoName:    entry.RepoName,
			Status:      store.SessionStatus(entry.Status),
			SnapshotAge: snapshotAge,
			Prompt:      entry.Prompt,
		}
	}
	nodes := make([]SessionGraphNode, 0, len(seen))
	for _, n := range seen {
		nodes = append(nodes, n)
	}
	return nodes, len(nodes) > 0
}

func readLastLines(path string, n int) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	all := splitStringLines(string(data))
	if len(all) > n {
		all = all[len(all)-n:]
	}
	return all, nil
}

func splitStringLines(s string) []string {
	var lines []string
	start := 0
	for i, b := range s {
		if b == '\n' {
			if line := s[start:i]; line != "" {
				lines = append(lines, line)
			}
			start = i + 1
		}
	}
	if start < len(s) && s[start:] != "" {
		lines = append(lines, s[start:])
	}
	return lines
}

// ---------------------------------------------------------------------------
// RecoveryCheckpoint — periodic lightweight state snapshots
// ---------------------------------------------------------------------------

// CheckpointData captures a minimal snapshot of resumer state.
type CheckpointData struct {
	CheckpointID string              `json:"checkpoint_id"`
	CreatedAt    time.Time           `json:"created_at"`
	Sessions     []CheckpointSession `json:"sessions"`
}

// CheckpointSession is a minimal session record stored in a checkpoint.
type CheckpointSession struct {
	SessionID string              `json:"session_id"`
	Provider  store.Provider      `json:"provider"`
	RepoPath  string              `json:"repo_path"`
	Status    store.SessionStatus `json:"status"`
}

// RecoveryCheckpoint takes periodic snapshots of resumer state to disk so
// Planner can rebuild the session graph after a restart.
type RecoveryCheckpoint struct {
	mu          sync.Mutex
	dir         string
	resumer     SessionResumer
	maxKeep     int
	lastWritten string
}

// NewRecoveryCheckpoint creates a RecoveryCheckpoint writing to dir.
// maxKeep bounds how many checkpoint files are retained (0 -> 10).
func NewRecoveryCheckpoint(dir string, resumer SessionResumer, maxKeep int) *RecoveryCheckpoint {
	if maxKeep <= 0 {
		maxKeep = 10
	}
	return &RecoveryCheckpoint{dir: dir, resumer: resumer, maxKeep: maxKeep}
}

// Snapshot captures resumer state and writes it atomically to dir.
func (rc *RecoveryCheckpoint) Snapshot(now time.Time) (string, error) {
	if rc.resumer == nil {
		return "", fmt.Errorf("recovery_checkpoint: nil resumer")
	}
	if err := os.MkdirAll(rc.dir, 0o700); err != nil {
		return "", fmt.Errorf("recovery_checkpoint: mkdir: %w", err)
	}

	sessions := rc.resumer.List("")
	data := CheckpointData{CheckpointID: fmt.Sprintf("ckpt-%d", now.UnixNano()), CreatedAt: now.UTC()}
	for _, sess := range sessions {
		if sess == nil {
			continue
		}
		sess.Lock()
		data.Sessions = append(data.Sessions, CheckpointSession{
			SessionID: sess.ID,
			Provider:  sess.Provider,
			RepoPath:  sess.RepoPath,
			Status:    sess.Status,
		})
		sess.Unlock()
	}

	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return "", fmt.Errorf("recovery_checkpoint: marshal: %w", err)
	}

	name := fmt.Sprintf("checkpoint-%s.json", now.UTC().Format("20060102T150405Z"))
	path := filepath.Join(rc.dir, name)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return "", fmt.Errorf("recovery_checkpoint: write: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("recovery_checkpoint: rename: %w", err)
	}

	rc.mu.Lock()
	rc.lastWritten = path
	rc.mu.Unlock()
	_ = rc.prune()
	return path, nil
}

// LastWritten returns the path of the most recently written checkpoint file.
func (rc *RecoveryCheckpoint) LastWritten() string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.lastWritten
}

// LoadLatest reads and returns the most recent checkpoint from dir.
func (rc *RecoveryCheckpoint) LoadLatest() (*CheckpointData, error) {
	entries, err := os.ReadDir(rc.dir)
	if err != nil {
		return nil, fmt.Errorf("recovery_checkpoint: readdir: %w", err)
	}
	var latest string
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		if e.Name() > latest {
			latest = e.Name()
		}
	}
	if latest == "" {
		return nil, fmt.Errorf("recovery_checkpoint: no checkpoint files found in %s", rc.dir)
	}
	data, err := os.ReadFile(filepath.Join(rc.dir, latest))
	if err != nil {
		return nil, fmt.Errorf("recovery_checkpoint: read %s: %w", latest, err)
	}
	var ckpt CheckpointData
	if err := json.Unmarshal(data, &ckpt); err != nil {
		return nil, fmt.Errorf("recovery_checkpoint: decode %s: %w", latest, err)
	}
	return &ckpt, nil
}

func (rc *RecoveryCheckpoint) prune() error {
	entries, err := os.ReadDir(rc.dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".json" {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	rc.mu.Lock()
	keep := rc.maxKeep
	rc.mu.Unlock()
	for len(names) > keep {
		_ = os.Remove(filepath.Join(rc.dir, names[0]))
		names = names[1:]
	}
	return nil
}

// Run starts a background loop calling Snapshot every interval until ctx is
// cancelled.
func (rc *RecoveryCheckpoint) Run(ctx context.Context, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-ticker.C:
				if _, err := rc.Snapshot(t); err != nil {
					slog.Warn("recovery_checkpoint: snapshot failed", "err", err)
				}
			}
		}
	}()
}
