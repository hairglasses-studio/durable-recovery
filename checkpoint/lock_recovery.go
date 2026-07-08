package checkpoint

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// DefaultLockFileRecoveryAge is the default staleness threshold for a lock
// file with no other freshness signal (heartbeat, live PID).
const DefaultLockFileRecoveryAge = time.Hour

// DefaultStateDirName is the repo-local directory this planner scans for
// lock files by default (StateDirName in LockFileRecoveryOptions overrides
// it). Callers embedding this in their own runtime should point it at
// wherever their session/worktree/task-claim locks actually live.
const DefaultStateDirName = ".durable-recovery"

// LockFileRecoveryCandidate is a stale lock file that can be removed safely.
type LockFileRecoveryCandidate struct {
	Path       string    `json:"path"`
	Scope      string    `json:"scope"`
	Reason     string    `json:"reason"`
	PID        int       `json:"pid,omitempty"`
	ModTime    time.Time `json:"mod_time"`
	AgeSeconds int64     `json:"age_seconds"`
}

// LockFileRecoverySkip records a lock file that was deliberately preserved.
type LockFileRecoverySkip struct {
	Path       string    `json:"path"`
	Scope      string    `json:"scope"`
	Reason     string    `json:"reason"`
	PID        int       `json:"pid,omitempty"`
	ModTime    time.Time `json:"mod_time"`
	AgeSeconds int64     `json:"age_seconds"`
}

// LockFileRecoveryPlan is the dry-run/apply contract for stale-lock recovery.
type LockFileRecoveryPlan struct {
	RepoPath       string                      `json:"repo_path"`
	MaxAge         string                      `json:"max_age"`
	DryRun         bool                        `json:"dry_run"`
	Candidates     []LockFileRecoveryCandidate `json:"candidates"`
	Skipped        []LockFileRecoverySkip      `json:"skipped"`
	Removed        []string                    `json:"removed,omitempty"`
	CandidateCount int                         `json:"candidate_count"`
	SkippedCount   int                         `json:"skipped_count"`
	RemovedCount   int                         `json:"removed_count"`
}

// LockFileRecoveryOptions makes lock recovery deterministic for tests and
// lets callers point the scanner at their own state-dir name.
type LockFileRecoveryOptions struct {
	MaxAge        time.Duration
	Now           time.Time
	StateDirName  string // defaults to DefaultStateDirName
	PIDAlive      func(int) bool
	WorktreeDirty func(string) bool
}

// PlanStaleLockFileRecovery scans repo-local lock files and reports stale
// candidates without mutating the filesystem.
func PlanStaleLockFileRecovery(repoPath string, maxAge time.Duration) (LockFileRecoveryPlan, error) {
	return PlanStaleLockFileRecoveryWithOptions(repoPath, LockFileRecoveryOptions{
		MaxAge: maxAge,
		Now:    time.Now(),
	})
}

// PlanStaleLockFileRecoveryWithOptions is the deterministic planner used by
// tests and startup preflight.
func PlanStaleLockFileRecoveryWithOptions(repoPath string, opts LockFileRecoveryOptions) (LockFileRecoveryPlan, error) {
	repoPath = strings.TrimSpace(repoPath)
	if repoPath == "" {
		return LockFileRecoveryPlan{}, fmt.Errorf("lock file recovery: repo path is empty")
	}
	if opts.MaxAge <= 0 {
		opts.MaxAge = DefaultLockFileRecoveryAge
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	if opts.StateDirName == "" {
		opts.StateDirName = DefaultStateDirName
	}
	if opts.PIDAlive == nil {
		opts.PIDAlive = pidAlive
	}
	customWorktreeDirty := opts.WorktreeDirty

	plan := LockFileRecoveryPlan{
		RepoPath: repoPath,
		MaxAge:   opts.MaxAge.String(),
	}
	paths, err := discoverRepoLockFiles(repoPath, opts.StateDirName)
	if err != nil {
		return plan, err
	}
	cutoff := opts.Now.Add(-opts.MaxAge)
	for _, path := range paths {
		info, err := os.Lstat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			plan.Skipped = append(plan.Skipped, lockFileSkip(path, lockFileScope(repoPath, path, opts.StateDirName), "stat_failed", 0, time.Time{}, 0))
			continue
		}
		scope := lockFileScope(repoPath, path, opts.StateDirName)
		if info.Mode()&os.ModeSymlink != 0 {
			plan.Skipped = append(plan.Skipped, lockFileSkip(path, scope, "symlink", 0, info.ModTime(), opts.Now.Sub(info.ModTime())))
			continue
		}
		if !info.Mode().IsRegular() {
			plan.Skipped = append(plan.Skipped, lockFileSkip(path, scope, "not_regular_file", 0, info.ModTime(), opts.Now.Sub(info.ModTime())))
			continue
		}
		age := opts.Now.Sub(info.ModTime())
		meta := lockFileMeta(path)
		pid := meta.PID
		if pid > 0 && opts.PIDAlive(pid) {
			plan.Skipped = append(plan.Skipped, lockFileSkip(path, scope, "active_pid", pid, info.ModTime(), age))
			continue
		}
		if meta.HeartbeatAt > 0 && opts.Now.Sub(time.Unix(0, meta.HeartbeatAt)) < opts.MaxAge {
			plan.Skipped = append(plan.Skipped, lockFileSkip(path, scope, "fresh_heartbeat", pid, info.ModTime(), age))
			continue
		}
		if info.ModTime().After(cutoff) {
			plan.Skipped = append(plan.Skipped, lockFileSkip(path, scope, "fresh", pid, info.ModTime(), age))
			continue
		}
		if worktreeRoot := lockWorktreeRoot(repoPath, path, opts.StateDirName); worktreeRoot != "" {
			dirty := worktreeIsDirtyIgnoringPath(worktreeRoot, path)
			if customWorktreeDirty != nil {
				dirty = customWorktreeDirty(worktreeRoot)
			}
			if dirty {
				plan.Skipped = append(plan.Skipped, lockFileSkip(path, scope, "dirty_worktree", pid, info.ModTime(), age))
				continue
			}
		}
		reason := "stale_lock_file"
		if pid > 0 {
			reason = "stale_pid_lock"
		}
		if scope == "task_claim_lock" && isTerminalTaskClaim(meta.Status) {
			reason = "terminal_task_claim_lock"
		}
		plan.Candidates = append(plan.Candidates, LockFileRecoveryCandidate{
			Path:       path,
			Scope:      scope,
			Reason:     reason,
			PID:        pid,
			ModTime:    info.ModTime(),
			AgeSeconds: int64(age.Seconds()),
		})
	}
	plan.CandidateCount = len(plan.Candidates)
	plan.SkippedCount = len(plan.Skipped)
	return plan, nil
}

// RecoverStaleLockFiles removes stale lock candidates when dryRun is false.
func RecoverStaleLockFiles(repoPath string, maxAge time.Duration, dryRun bool) (LockFileRecoveryPlan, error) {
	plan, err := PlanStaleLockFileRecovery(repoPath, maxAge)
	if err != nil {
		return plan, err
	}
	plan.DryRun = dryRun
	if dryRun {
		return plan, nil
	}
	for _, candidate := range plan.Candidates {
		if err := os.Remove(candidate.Path); err != nil {
			plan.Skipped = append(plan.Skipped, lockFileSkip(candidate.Path, candidate.Scope, "remove_failed: "+err.Error(), candidate.PID, candidate.ModTime, time.Duration(candidate.AgeSeconds)*time.Second))
			continue
		}
		plan.Removed = append(plan.Removed, candidate.Path)
	}
	plan.RemovedCount = len(plan.Removed)
	plan.SkippedCount = len(plan.Skipped)
	return plan, nil
}

func discoverRepoLockFiles(repoPath, stateDirName string) ([]string, error) {
	var paths []string
	addIfExists := func(path string) {
		if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() {
			paths = append(paths, path)
		}
	}
	addIfExists(filepath.Join(repoPath, ".git", "index.lock"))

	stateDir := filepath.Join(repoPath, stateDirName)
	if err := filepath.WalkDir(stateDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		name := entry.Name()
		parent := filepath.Base(filepath.Dir(path))
		if isLockFileName(name, parent) {
			paths = append(paths, path)
		}
		return nil
	}); err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	sort.Strings(paths)
	return paths, nil
}

func lockFileScope(repoPath, path, stateDirName string) string {
	cleanRepo := filepath.Clean(repoPath)
	cleanPath := filepath.Clean(path)
	if cleanPath == filepath.Join(cleanRepo, ".git", "index.lock") {
		return "repo_git_index"
	}
	rel, err := filepath.Rel(cleanRepo, cleanPath)
	if err != nil {
		return "unknown"
	}
	rel = filepath.ToSlash(rel)
	prefix := stateDirName + "/"
	if strings.HasPrefix(rel, prefix+"worktrees/") {
		if strings.HasSuffix(rel, "/.git/index.lock") {
			return "worktree_git_index"
		}
		return "worktree_lock"
	}
	if rel == stateDirName+"/leader.lock" {
		return "leader_lock"
	}
	if strings.HasPrefix(rel, prefix+".leader.lock.") && strings.HasSuffix(rel, ".tmp") {
		return "leader_temp_lock"
	}
	if strings.HasPrefix(rel, prefix+"claimed_tasks/") {
		return "task_claim_lock"
	}
	if strings.HasPrefix(rel, prefix+"sessions/") {
		return "session_lock"
	}
	if strings.HasPrefix(rel, prefix) {
		return "state_dir_lock"
	}
	return "unknown"
}

type lockFileMetadata struct {
	PID         int
	Status      string
	HeartbeatAt int64
}

func lockFileMeta(path string) lockFileMetadata {
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 || len(data) > 4096 {
		return lockFileMetadata{}
	}
	raw := strings.TrimSpace(string(data))
	var partial struct {
		PID         int    `json:"pid"`
		Status      string `json:"status"`
		HeartbeatAt int64  `json:"heartbeat_at_unix_ns"`
	}
	meta := lockFileMetadata{}
	if err := json.Unmarshal([]byte(raw), &partial); err == nil {
		meta.PID = partial.PID
		meta.Status = strings.ToLower(strings.TrimSpace(partial.Status))
		meta.HeartbeatAt = partial.HeartbeatAt
		if meta.PID > 0 || meta.Status != "" || meta.HeartbeatAt > 0 {
			return meta
		}
	}
	if pid, err := strconv.Atoi(raw); err == nil && pid > 0 {
		meta.PID = pid
		return meta
	}
	lower := strings.ToLower(raw)
	idx := strings.Index(lower, "pid")
	if idx < 0 {
		return meta
	}
	for _, token := range strings.FieldsFunc(raw[idx:], func(r rune) bool {
		return r < '0' || r > '9'
	}) {
		pid, err := strconv.Atoi(token)
		if err == nil && pid > 0 {
			meta.PID = pid
			return meta
		}
	}
	return meta
}

func isLockFileName(name, parent string) bool {
	if name == ".lock" || strings.HasSuffix(name, ".lock") || (name == "index.lock" && parent == ".git") {
		return true
	}
	return strings.HasPrefix(name, ".leader.lock.") && strings.HasSuffix(name, ".tmp")
}

func lockWorktreeRoot(repoPath, path, stateDirName string) string {
	rel, err := filepath.Rel(filepath.Clean(repoPath), filepath.Clean(path))
	if err != nil {
		return ""
	}
	rel = filepath.ToSlash(rel)
	prefix := stateDirName + "/worktrees/"
	if !strings.HasPrefix(rel, prefix) {
		return ""
	}
	if strings.HasSuffix(rel, "/.git/index.lock") {
		return filepath.Dir(filepath.Dir(path))
	}
	if filepath.Base(path) == ".lock" {
		return filepath.Dir(path)
	}
	if strings.HasSuffix(path, ".lock") {
		return strings.TrimSuffix(path, ".lock")
	}
	return ""
}

func isTerminalTaskClaim(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "failed", "cancelled", "canceled", "stopped":
		return true
	default:
		return false
	}
}

func lockFileSkip(path, scope, reason string, pid int, modTime time.Time, age time.Duration) LockFileRecoverySkip {
	return LockFileRecoverySkip{
		Path:       path,
		Scope:      scope,
		Reason:     reason,
		PID:        pid,
		ModTime:    modTime,
		AgeSeconds: int64(age.Seconds()),
	}
}

func worktreeIsDirtyIgnoringPath(path, ignoredPath string) bool {
	cmd := exec.Command("git", "-C", path, "status", "--porcelain", "--untracked-files=all")
	out, err := cmd.Output()
	if err != nil {
		return true
	}
	ignoredRel := ""
	if rel, err := filepath.Rel(path, ignoredPath); err == nil {
		ignoredRel = filepath.ToSlash(rel)
	}
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		statusPath := strings.TrimSpace(line)
		if len(line) > 3 {
			statusPath = strings.TrimSpace(line[3:])
		}
		statusPath = strings.Trim(statusPath, `"`)
		if ignoredRel != "" && (statusPath == ignoredRel || statusPath == "./"+ignoredRel) {
			continue
		}
		return true
	}
	return false
}

func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}
