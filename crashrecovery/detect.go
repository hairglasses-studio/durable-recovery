package crashrecovery

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hairglasses-studio/durable-recovery/journal"
	"github.com/hairglasses-studio/durable-recovery/store"
)

// ---------------------------------------------------------------------------
// Claude Code state file types
//
// Claude Code (the CLI) tracks its own live sessions under $HOME/.claude —
// sessions/*.json for process metadata, tasks/<session>/*.json for the task
// list, and history.jsonl for last-activity timestamps. Reading these is
// the same trick a `ps`-based supervisor uses: no MCP round-trip, no
// network call, just the CLI's own on-disk bookkeeping.
// ---------------------------------------------------------------------------

type claudeSessionFile struct {
	PID       int    `json:"pid"`
	SessionID string `json:"sessionId"`
	CWD       string `json:"cwd"`
	StartedAt int64  `json:"startedAt"` // Unix ms
	Name      string `json:"name,omitempty"`
}

type claudeTaskFile struct {
	ID      string `json:"id"`
	Subject string `json:"subject"`
	Status  string `json:"status"` // pending, in_progress, completed
}

// ---------------------------------------------------------------------------
// Recovery plan types
// ---------------------------------------------------------------------------

// CrashRecoveryPlan is the output of crash detection and analysis.
type CrashRecoveryPlan struct {
	DetectedAt       time.Time            `json:"detected_at"`
	Severity         string               `json:"severity"` // none, minor, major, catastrophic
	SessionsToResume []RecoverableSession `json:"sessions_to_resume"`
	ReposToVerify    []string             `json:"repos_to_verify"`
	TotalSessions    int                  `json:"total_sessions"`
	AliveCount       int                  `json:"alive_count"`
	DeadCount        int                  `json:"dead_count"`
	RecoveryOpID     string               `json:"recovery_op_id,omitempty"`
}

// RecoveryBudgetEnvelope constrains spending on crash-recovery operations.
type RecoveryBudgetEnvelope struct {
	TotalBudgetUSD float64
	SpentUSD       float64
	PerSessionCap  float64
	mu             sync.Mutex
}

// NewRecoveryBudgetEnvelope creates a recovery budget with the given limits.
func NewRecoveryBudgetEnvelope(totalBudget, perSessionCap float64) *RecoveryBudgetEnvelope {
	return &RecoveryBudgetEnvelope{TotalBudgetUSD: totalBudget, PerSessionCap: perSessionCap}
}

// CanSpend returns true if the remaining budget can accommodate cost.
func (rb *RecoveryBudgetEnvelope) CanSpend(cost float64) bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.TotalBudgetUSD-rb.SpentUSD >= cost
}

// RecordSpend adds cost to the spent total.
func (rb *RecoveryBudgetEnvelope) RecordSpend(amount float64) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.SpentUSD += amount
}

// Remaining returns remaining budget.
func (rb *RecoveryBudgetEnvelope) Remaining() float64 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.TotalBudgetUSD - rb.SpentUSD
}

// CrashRecoveryPolicy controls when and how crash recovery auto-executes.
type CrashRecoveryPolicy struct {
	Enabled               bool
	AutoExecuteOnSeverity map[string]bool
	MaxAutoRecoveryCost   float64
	PerSessionBudget      float64
	MaxConcurrent         int
	CooldownAfterRecovery time.Duration
}

// DefaultCrashRecoveryPolicy returns a conservative, opt-in-by-default policy.
func DefaultCrashRecoveryPolicy() CrashRecoveryPolicy {
	return CrashRecoveryPolicy{
		Enabled: false,
		AutoExecuteOnSeverity: map[string]bool{
			"none":         false,
			"minor":        false,
			"major":        true,
			"catastrophic": true,
		},
		MaxAutoRecoveryCost:   5.00,
		PerSessionBudget:      1.00,
		MaxConcurrent:         1,
		CooldownAfterRecovery: 10 * time.Minute,
	}
}

// CrashRecoveryPolicyForAutonomy returns a policy that is enabled once the
// autonomy level reaches journal.LevelAutoRecover, so unattended runs
// auto-recover crashed sessions instead of waiting for a human relaunch.
func CrashRecoveryPolicyForAutonomy(level journal.AutonomyLevel) CrashRecoveryPolicy {
	p := DefaultCrashRecoveryPolicy()
	p.Enabled = level >= journal.LevelAutoRecover
	return p
}

// ShouldAutoExecute returns true if the policy allows auto-execution for severity.
func (p CrashRecoveryPolicy) ShouldAutoExecute(severity string) bool {
	if !p.Enabled {
		return false
	}
	allowed, ok := p.AutoExecuteOnSeverity[severity]
	return ok && allowed
}

// RecoverableSession holds enriched metadata for a dead CLI session.
type RecoverableSession struct {
	SessionID       string         `json:"session_id"`
	RepoPath        string         `json:"repo_path"`
	RepoName        string         `json:"repo_name"`
	SessionName     string         `json:"session_name,omitempty"`
	Provider        store.Provider `json:"provider,omitempty"`
	Priority        int            `json:"priority"` // 1 = highest
	OpenTasks       int            `json:"open_tasks"`
	TotalTasks      int            `json:"total_tasks"`
	LastActivity    time.Time      `json:"last_activity"`
	HasUncommitted  bool           `json:"has_uncommitted"`
	UnpushedCommits int            `json:"unpushed_commits"`
	ResumePrompt    string         `json:"resume_prompt"`
}

// VerificationResult holds post-recovery state for a single session.
type VerificationResult struct {
	SessionID       string `json:"session_id"`
	RepoPath        string `json:"repo_path"`
	RepoName        string `json:"repo_name"`
	RalphSessionID  string `json:"resumed_session_id,omitempty"`
	RalphStatus     string `json:"resumed_status,omitempty"`
	TotalTasks      int    `json:"total_tasks"`
	CompletedTasks  int    `json:"completed_tasks"`
	HasUncommitted  bool   `json:"has_uncommitted"`
	UnpushedCommits int    `json:"unpushed_commits"`
	Clean           bool   `json:"clean"`
}

// ---------------------------------------------------------------------------
// Orchestrator
// ---------------------------------------------------------------------------

// Orchestrator detects and (optionally) recovers from crashed CLI sessions.
// OnEvent, if set, receives a best-effort notification for each lifecycle
// milestone (crash detected, recovery started/finished, per-session
// failures) — it defaults to nil (no-op), matching the injectable-callback
// pattern used elsewhere in this module rather than depending on a full
// pub/sub event bus.
type Orchestrator struct {
	resumer SessionResumer
	store   store.Store
	OnEvent func(kind string, data map[string]any)

	// StateDir is the directory DetectCrash reads session, task and history
	// files from. Empty means $HOME/.claude.
	StateDir string

	mu               sync.Mutex
	lastCheck        time.Time
	lastPlan         *CrashRecoveryPlan
	recoveryActive   bool
	resumedSessions  map[string]string // claude session ID -> resumed session ID
	budget           *RecoveryBudgetEnvelope
	policy           CrashRecoveryPolicy
	failedRecoveries int
	lastRecovery     time.Time
}

// NewOrchestrator creates a new recovery orchestrator.
func NewOrchestrator(resumer SessionResumer, st store.Store) *Orchestrator {
	return &Orchestrator{
		resumer:         resumer,
		store:           st,
		resumedSessions: make(map[string]string),
		policy:          DefaultCrashRecoveryPolicy(),
	}
}

func (o *Orchestrator) emit(kind string, data map[string]any) {
	if o.OnEvent == nil {
		return
	}
	o.OnEvent(kind, data)
}

// SetBudget attaches a recovery budget envelope.
func (o *Orchestrator) SetBudget(b *RecoveryBudgetEnvelope) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.budget = b
}

// SetPolicy sets the crash recovery policy.
func (o *Orchestrator) SetPolicy(p CrashRecoveryPolicy) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.policy = p
}

// Policy returns the current crash recovery policy.
func (o *Orchestrator) Policy() CrashRecoveryPolicy {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.policy
}

// LastRecovery returns the time of the last recovery execution.
func (o *Orchestrator) LastRecovery() time.Time {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lastRecovery
}

// FailedRecoveries returns the count of consecutive failed recovery attempts.
func (o *Orchestrator) FailedRecoveries() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.failedRecoveries
}

// ---------------------------------------------------------------------------
// Detection
// ---------------------------------------------------------------------------

// DetectCrash scans $HOME/.claude/sessions for dead processes within window
// and returns a recovery plan if the dead-session count meets threshold.
func (o *Orchestrator) DetectCrash(ctx context.Context, window time.Duration, threshold int) (*CrashRecoveryPlan, error) {
	claudeDir := o.StateDir
	if claudeDir == "" {
		claudeDir = claudeBaseDir()
	}

	sessions, err := loadClaudeSessions(claudeDir)
	if err != nil {
		return nil, fmt.Errorf("load sessions: %w", err)
	}
	lastActivity := loadClaudeHistoryIndex(claudeDir)
	cutoff := time.Now().Add(-window)

	plan := &CrashRecoveryPlan{DetectedAt: time.Now(), TotalSessions: len(sessions)}

	for _, s := range sessions {
		startedAt := time.UnixMilli(s.StartedAt)
		la := lastActivity[s.SessionID]
		if la.IsZero() {
			la = startedAt
		}
		if la.Before(cutoff) && startedAt.Before(cutoff) {
			continue
		}

		if pidAlive(s.PID) {
			plan.AliveCount++
			continue
		}
		plan.DeadCount++

		rs := RecoverableSession{
			SessionID:    s.SessionID,
			RepoPath:     s.CWD,
			RepoName:     filepath.Base(s.CWD),
			SessionName:  s.Name,
			LastActivity: la,
		}

		tasks := loadClaudeTasks(claudeDir, s.SessionID)
		rs.TotalTasks = len(tasks)
		for _, t := range tasks {
			if t.Status != "completed" {
				rs.OpenTasks++
			}
		}

		if isGitRepo(s.CWD) {
			rs.HasUncommitted = hasUncommittedChanges(ctx, s.CWD)
			rs.UnpushedCommits = countUnpushedCommits(ctx, s.CWD)
			plan.ReposToVerify = appendUnique(plan.ReposToVerify, s.CWD)
		}

		rs.ResumePrompt = buildResumePrompt(rs)
		plan.SessionsToResume = append(plan.SessionsToResume, rs)
	}

	sort.Slice(plan.SessionsToResume, func(i, j int) bool {
		a, b := plan.SessionsToResume[i], plan.SessionsToResume[j]
		if a.OpenTasks != b.OpenTasks {
			return a.OpenTasks > b.OpenTasks
		}
		return a.LastActivity.After(b.LastActivity)
	})
	for i := range plan.SessionsToResume {
		plan.SessionsToResume[i].Priority = i + 1
	}

	switch {
	case plan.DeadCount >= 6:
		plan.Severity = "catastrophic"
	case plan.DeadCount >= 3:
		plan.Severity = "major"
	case plan.DeadCount >= threshold:
		plan.Severity = "minor"
	default:
		plan.Severity = "none"
	}

	if plan.DeadCount >= threshold && o.store != nil {
		op := &store.RecoveryOp{
			ID:            fmt.Sprintf("rec-%d", time.Now().UnixNano()),
			Severity:      plan.Severity,
			Status:        store.RecoveryOpDetected,
			TotalSessions: plan.TotalSessions,
			AliveCount:    plan.AliveCount,
			DeadCount:     plan.DeadCount,
			TriggerSource: "supervisor",
			DetectedAt:    plan.DetectedAt,
		}
		o.mu.Lock()
		if o.budget != nil {
			op.BudgetCapUSD = o.budget.TotalBudgetUSD
		}
		o.mu.Unlock()
		if err := o.store.SaveRecoveryOp(ctx, op); err != nil {
			slog.Warn("crash_recovery: failed to persist recovery op", "error", err)
			o.emit("crash_recovery.persist_recovery_op_failed", map[string]any{"error": err.Error(), "recovery_op_id": op.ID})
		}
		plan.RecoveryOpID = op.ID
	}

	o.mu.Lock()
	o.lastCheck = time.Now()
	o.lastPlan = plan
	o.mu.Unlock()

	return plan, nil
}

// HasCrash returns true if the most recent detection found enough dead sessions.
func (o *Orchestrator) HasCrash(threshold int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lastPlan != nil && o.lastPlan.DeadCount >= threshold
}

// LastPlan returns the most recent recovery plan.
func (o *Orchestrator) LastPlan() *CrashRecoveryPlan {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lastPlan
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

// ExecuteRecovery resumes every session in the plan in priority order,
// launching up to maxConcurrent at once through the attached SessionResumer.
func (o *Orchestrator) ExecuteRecovery(ctx context.Context, plan *CrashRecoveryPlan, maxConcurrent int) error {
	if len(plan.SessionsToResume) == 0 {
		return nil
	}
	o.mu.Lock()
	if o.recoveryActive {
		o.mu.Unlock()
		return fmt.Errorf("recovery already in progress")
	}
	o.recoveryActive = true
	o.mu.Unlock()
	defer func() {
		o.mu.Lock()
		o.recoveryActive = false
		o.mu.Unlock()
	}()

	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}
	slog.Info("crash_recovery: starting recovery", "sessions", len(plan.SessionsToResume), "severity", plan.Severity, "max_concurrent", maxConcurrent)

	if plan.RecoveryOpID != "" && o.store != nil {
		if op, err := o.store.GetRecoveryOp(ctx, plan.RecoveryOpID); err == nil {
			now := time.Now()
			op.Status = store.RecoveryOpExecuting
			op.StartedAt = &now
			_ = o.store.SaveRecoveryOp(ctx, op)
		}
	}
	o.emit("recovery_started", map[string]any{"count": len(plan.SessionsToResume), "severity": plan.Severity})

	sem := make(chan struct{}, maxConcurrent)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	var resumedCount, failedCount int

	for _, rs := range plan.SessionsToResume {
		if ctx.Err() != nil {
			break
		}
		o.mu.Lock()
		budget := o.budget
		o.mu.Unlock()
		if budget != nil && !budget.CanSpend(0.10) {
			slog.Warn("crash_recovery: budget exhausted, stopping recovery", "remaining", budget.Remaining())
			o.emit("recovery_budget_exhausted", map[string]any{"remaining": budget.Remaining()})
			break
		}

		rs := rs
		var actionID string
		if plan.RecoveryOpID != "" && o.store != nil {
			action := &store.RecoveryAction{
				ID:              fmt.Sprintf("act-%d", time.Now().UnixNano()),
				RecoveryOpID:    plan.RecoveryOpID,
				ClaudeSessionID: rs.SessionID,
				RepoPath:        rs.RepoPath,
				RepoName:        rs.RepoName,
				Priority:        rs.Priority,
				Status:          store.ActionPending,
				CreatedAt:       time.Now(),
			}
			_ = o.store.SaveRecoveryAction(ctx, action)
			actionID = action.ID
		}

		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			if actionID != "" && o.store != nil {
				_ = o.store.UpdateRecoveryActionStatus(ctx, actionID, store.ActionExecuting, "")
			}

			sess, err := o.resumeSession(ctx, rs)
			if err != nil {
				slog.Warn("crash_recovery: failed to resume session", "session_id", rs.SessionID, "repo", rs.RepoName, "error", err)
				o.emit("resume_failed", map[string]any{"session_id": rs.SessionID, "repo_name": rs.RepoName, "repo_path": rs.RepoPath, "error": err.Error()})
				if actionID != "" && o.store != nil {
					_ = o.store.UpdateRecoveryActionStatus(ctx, actionID, store.ActionFailed, err.Error())
				}
				mu.Lock()
				errs = append(errs, fmt.Errorf("%s (%s): %w", rs.RepoName, rs.SessionID, err))
				failedCount++
				mu.Unlock()
				return
			}

			slog.Info("crash_recovery: resumed session", "claude_session", rs.SessionID, "resumed_session", sess.ID, "repo", rs.RepoName)
			if actionID != "" && o.store != nil {
				_ = o.store.UpdateRecoveryActionStatus(ctx, actionID, store.ActionSucceeded, "")
			}
			o.mu.Lock()
			o.resumedSessions[rs.SessionID] = sess.ID
			o.mu.Unlock()
			mu.Lock()
			resumedCount++
			mu.Unlock()
		}()
	}
	wg.Wait()

	if plan.RecoveryOpID != "" && o.store != nil {
		if op, err := o.store.GetRecoveryOp(ctx, plan.RecoveryOpID); err == nil {
			now := time.Now()
			op.CompletedAt = &now
			op.ResumedCount = resumedCount
			op.FailedCount = failedCount
			if failedCount > 0 && resumedCount == 0 {
				op.Status = store.RecoveryOpFailed
			} else {
				op.Status = store.RecoveryOpCompleted
			}
			if len(errs) > 0 {
				op.ErrorMsg = errs[0].Error()
			}
			_ = o.store.SaveRecoveryOp(ctx, op)
		}
	}

	o.mu.Lock()
	o.lastRecovery = time.Now()
	if failedCount > 0 && resumedCount == 0 {
		o.failedRecoveries++
	} else {
		o.failedRecoveries = 0
	}
	o.mu.Unlock()

	if len(errs) > 0 {
		return fmt.Errorf("recovery completed with %d errors: %v", len(errs), errs[0])
	}
	return nil
}

func (o *Orchestrator) resumeSession(ctx context.Context, rs RecoverableSession) (*store.Session, error) {
	provider := rs.Provider
	if provider == "" {
		provider = store.ProviderClaude
	}
	return o.resumer.Resume(ctx, rs.RepoPath, provider, rs.SessionID, rs.ResumePrompt)
}

// VerifyRecovery checks that recovered sessions actually pushed their work.
func (o *Orchestrator) VerifyRecovery(ctx context.Context, plan *CrashRecoveryPlan) []VerificationResult {
	var results []VerificationResult
	for _, rs := range plan.SessionsToResume {
		result := VerificationResult{SessionID: rs.SessionID, RepoPath: rs.RepoPath, RepoName: rs.RepoName}

		tasks := loadClaudeTasks(claudeBaseDir(), rs.SessionID)
		for _, t := range tasks {
			result.TotalTasks++
			if t.Status == "completed" {
				result.CompletedTasks++
			}
		}
		if isGitRepo(rs.RepoPath) {
			result.HasUncommitted = hasUncommittedChanges(ctx, rs.RepoPath)
			result.UnpushedCommits = countUnpushedCommits(ctx, rs.RepoPath)
			result.Clean = !result.HasUncommitted && result.UnpushedCommits == 0
		}
		o.mu.Lock()
		if resumedID, ok := o.resumedSessions[rs.SessionID]; ok {
			result.RalphSessionID = resumedID
			if o.store != nil {
				if sess, err := o.store.GetSession(ctx, resumedID); err == nil {
					result.RalphStatus = string(sess.Status)
				}
			}
		}
		o.mu.Unlock()
		results = append(results, result)
	}
	return results
}

// ---------------------------------------------------------------------------
// File-reading helpers (reads $HOME/.claude directly)
// ---------------------------------------------------------------------------

func claudeBaseDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".claude")
}

func loadClaudeSessions(claudeDir string) ([]claudeSessionFile, error) {
	dir := filepath.Join(claudeDir, "sessions")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var sessions []claudeSessionFile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		var meta claudeSessionFile
		if err := json.Unmarshal(data, &meta); err != nil {
			continue
		}
		sessions = append(sessions, meta)
	}
	return sessions, nil
}

func loadClaudeHistoryIndex(claudeDir string) map[string]time.Time {
	path := filepath.Join(claudeDir, "history.jsonl")
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	index := make(map[string]time.Time)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		sid, _ := entry["sessionId"].(string)
		if sid == "" {
			continue
		}
		ts, _ := entry["timestamp"].(float64)
		if ts > 0 {
			t := time.UnixMilli(int64(ts))
			if t.After(index[sid]) {
				index[sid] = t
			}
		}
	}
	return index
}

func loadClaudeTasks(claudeDir, sessionID string) []claudeTaskFile {
	dir := filepath.Join(claudeDir, "tasks", sessionID)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var tasks []claudeTaskFile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		var task claudeTaskFile
		if err := json.Unmarshal(data, &task); err != nil {
			continue
		}
		tasks = append(tasks, task)
	}
	return tasks
}

// ---------------------------------------------------------------------------
// Git helpers
// ---------------------------------------------------------------------------

func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}

func isGitRepo(path string) bool {
	_, err := os.Stat(filepath.Join(path, ".git"))
	return err == nil
}

func hasUncommittedChanges(ctx context.Context, repoPath string) bool {
	out, err := gitCmd(ctx, repoPath, "status", "--porcelain")
	if err != nil {
		return false
	}
	return strings.TrimSpace(out) != ""
}

func countUnpushedCommits(ctx context.Context, repoPath string) int {
	for _, base := range []string{"origin/main", "origin/master"} {
		out, err := gitCmd(ctx, repoPath, "log", base+"..HEAD", "--oneline")
		if err != nil {
			continue
		}
		out = strings.TrimSpace(out)
		if out == "" {
			return 0
		}
		return len(strings.Split(out, "\n"))
	}
	return 0
}

func gitCmd(ctx context.Context, repoPath string, args ...string) (string, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	fullArgs := append([]string{"-C", repoPath}, args...)
	cmd := exec.CommandContext(cmdCtx, "git", fullArgs...)
	out, err := cmd.Output()
	return string(out), err
}

// ---------------------------------------------------------------------------
// Misc helpers
// ---------------------------------------------------------------------------

func buildResumePrompt(rs RecoverableSession) string {
	var b strings.Builder
	b.WriteString("Continue from where you left off. ")
	if rs.OpenTasks > 0 {
		fmt.Fprintf(&b, "You have %d open tasks remaining (out of %d total). ", rs.OpenTasks, rs.TotalTasks)
	}
	b.WriteString("Check git status and review your task list before proceeding.")
	if rs.HasUncommitted {
		b.WriteString(" There are uncommitted changes in the working directory.")
	}
	if rs.UnpushedCommits > 0 {
		fmt.Fprintf(&b, " There are %d unpushed commits.", rs.UnpushedCommits)
	}
	return b.String()
}

func appendUnique(slice []string, s string) []string {
	if slices.Contains(slice, s) {
		return slice
	}
	return append(slice, s)
}
