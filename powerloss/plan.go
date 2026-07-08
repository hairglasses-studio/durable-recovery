// Package powerloss implements the deterministic power-loss-resume planner
// (PlanPowerLossResume) and a bounded executor (ExecutePowerLossResume) that
// carries out exactly the plan's actions: relaunching interrupted sessions
// and restarting marathon-style checkpoints in a terminal window. Planning
// and execution are deliberately separate functions — the plan is pure and
// side-effect-free; only the executor touches the filesystem or spawns
// processes, and only for actions the plan already decided on.
package powerloss

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/hairglasses-studio/durable-recovery/store"
)

const (
	defaultSessionAge        = 24 * time.Hour
	defaultCheckpointAge     = 24 * time.Hour
	futureSkew               = 5 * time.Minute
	checkpointLatestFileName = "latest.json"
	checkpointFilePrefix     = "cp-"
	checkpointFileSuffix     = ".json"
)

// ResumeOptions controls deterministic planning after an unexpected
// shutdown. It only reads persisted state; it never launches anything.
type ResumeOptions struct {
	RepoPath string
	Store    store.Store
	Now      func() time.Time

	MaxSessionAge    time.Duration
	MaxCheckpointAge time.Duration
}

// ResumePlan describes the deterministic resume/restart posture for a repo
// after a power loss.
type ResumePlan struct {
	CheckedAt        time.Time      `json:"checked_at"`
	RepoPath         string         `json:"repo_path"`
	RepoName         string         `json:"repo_name,omitempty"`
	SystemdUnit      SystemdUnit    `json:"systemd_unit"`
	LatestCheckpoint *Checkpoint    `json:"latest_checkpoint,omitempty"`
	Actions          []ResumeAction `json:"actions"`
	Warnings         []string       `json:"warnings,omitempty"`
}

// SystemdUnit describes the restart policy expected for unattended recovery
// after a host reboot. It is a template only — the planner never installs
// or mutates systemd units.
type SystemdUnit struct {
	Name        string `json:"name"`
	Restart     string `json:"restart"`
	RestartSec  int    `json:"restart_sec"`
	ExecStart   string `json:"exec_start"`
	UnitContent string `json:"unit_content"`
	InstallHint string `json:"install_hint"`
}

// Checkpoint mirrors a long-running-loop checkpoint payload so the planner
// can reason about repo-local recovery without depending on the loop
// runtime that produced it.
type Checkpoint struct {
	Path            string    `json:"path,omitempty"`
	Timestamp       time.Time `json:"timestamp"`
	CyclesCompleted int       `json:"cycles_completed"`
	SpentUSD        float64   `json:"spent_usd"`
	RunID           string    `json:"run_id,omitempty"`
}

// Decision describes the planner's recommendation for a target.
type Decision string

const (
	DecisionResume  Decision = "resume"
	DecisionRestart Decision = "restart"
	DecisionCleanup Decision = "cleanup"
	DecisionReject  Decision = "reject"
)

// Target identifies what a resume action refers to.
type Target string

const (
	TargetSession    Target = "session"
	TargetCheckpoint Target = "checkpoint"
	TargetWorktree   Target = "linked_worktree"
)

// ResumeAction captures one deterministic resume/restart/cleanup decision.
type ResumeAction struct {
	Target            Target              `json:"target"`
	Decision          Decision            `json:"decision"`
	SessionID         string              `json:"session_id,omitempty"`
	Provider          store.Provider      `json:"provider,omitempty"`
	ProviderSessionID string              `json:"provider_session_id,omitempty"`
	Status            store.SessionStatus `json:"status,omitempty"`
	RepoPath          string              `json:"repo_path"`
	RepoName          string              `json:"repo_name,omitempty"`
	LastActivity      time.Time           `json:"last_activity,omitempty"`
	Checkpoint        *Checkpoint         `json:"checkpoint,omitempty"`
	WorktreePath      string              `json:"worktree_path,omitempty"`
	CleanupKind       string              `json:"cleanup_kind,omitempty"`
	Force             bool                `json:"force,omitempty"`
	Reason            string              `json:"reason,omitempty"`
	CommandHint       string              `json:"command_hint,omitempty"`
	LaunchCommandHint string              `json:"launch_command_hint,omitempty"`
}

// PlanPowerLossResume inspects persisted sessions and repo-local checkpoints
// to produce a provider-free recovery plan after a power loss. It performs
// no writes and launches nothing.
func PlanPowerLossResume(ctx context.Context, opts ResumeOptions) (ResumePlan, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ResumePlan{}, err
	}
	opts = normalizeResumeOptions(opts)
	if opts.RepoPath == "" {
		return ResumePlan{}, fmt.Errorf("plan power-loss resume: repo path is required")
	}

	now := opts.Now().UTC()
	plan := ResumePlan{
		CheckedAt: now,
		RepoPath:  opts.RepoPath,
		RepoName:  filepath.Base(opts.RepoPath),
	}
	plan.SystemdUnit = buildSystemdUnit(opts.RepoPath)

	var actions []ResumeAction
	if opts.Store == nil {
		plan.Warnings = append(plan.Warnings, "session store unavailable; session resume candidates skipped")
	} else {
		if err := ctx.Err(); err != nil {
			return ResumePlan{}, err
		}
		sessions, err := opts.Store.ListSessions(ctx, store.ListOpts{RepoPath: opts.RepoPath})
		if err != nil {
			return ResumePlan{}, fmt.Errorf("plan power-loss resume: list sessions: %w", err)
		}
		for _, sess := range sessions {
			if sess == nil || !isResumeStatus(sess.Status) {
				continue
			}
			actions = append(actions, buildSessionAction(sess, opts, now))
		}
	}

	checkpointAction, checkpoint, warnings := buildCheckpointAction(opts.RepoPath, opts.MaxCheckpointAge, now)
	if checkpoint != nil {
		plan.LatestCheckpoint = checkpoint
	}
	plan.Warnings = append(plan.Warnings, warnings...)
	if checkpointAction != nil {
		actions = append(actions, *checkpointAction)
	}

	sortActions(actions)
	plan.Actions = actions
	plan.Warnings = uniqueSorted(plan.Warnings)
	return plan, nil
}

func normalizeResumeOptions(opts ResumeOptions) ResumeOptions {
	opts.RepoPath = strings.TrimSpace(opts.RepoPath)
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.MaxSessionAge <= 0 {
		opts.MaxSessionAge = defaultSessionAge
	}
	if opts.MaxCheckpointAge <= 0 {
		opts.MaxCheckpointAge = defaultCheckpointAge
	}
	return opts
}

func isResumeStatus(status store.SessionStatus) bool {
	switch status {
	case store.StatusInterrupted, store.StatusRunning, store.StatusLaunching:
		return true
	default:
		return false
	}
}

func buildSessionAction(sess *store.Session, opts ResumeOptions, now time.Time) ResumeAction {
	action := ResumeAction{
		Target:            TargetSession,
		Decision:          DecisionReject,
		SessionID:         sess.ID,
		Provider:          sess.Provider,
		ProviderSessionID: strings.TrimSpace(sess.ProviderSessionID),
		Status:            sess.Status,
		RepoPath:          sess.RepoPath,
	}
	action.RepoName = strings.TrimSpace(sess.RepoName)
	if action.RepoName == "" {
		action.RepoName = filepath.Base(sess.RepoPath)
	}

	ts, ok := sessionActivityTime(sess)
	if !ok {
		action.Reason = "missing last activity or launch timestamp"
		return action
	}
	action.LastActivity = ts
	if ts.After(now.Add(futureSkew)) {
		action.Reason = "session timestamps are in the future"
		return action
	}
	if now.Sub(ts) > opts.MaxSessionAge {
		action.Reason = fmt.Sprintf("last activity %s exceeds max resume age %s", now.Sub(ts).Round(time.Second), opts.MaxSessionAge)
		return action
	}
	if strings.TrimSpace(string(sess.Provider)) == "" {
		action.Reason = "provider is missing"
		return action
	}
	if action.ProviderSessionID == "" {
		action.Reason = "provider session id is missing"
		return action
	}
	if !store.ResumeSafe(sess.Provider) {
		action.Reason = "provider resume support is unavailable"
		return action
	}

	action.Decision = DecisionResume
	action.Reason = fmt.Sprintf("resume %s session from %s", sess.Status, ts.UTC().Format(time.RFC3339))
	action.CommandHint = fmt.Sprintf("resume repo=%q provider=%q session_id=%q", sess.RepoPath, sess.Provider, action.ProviderSessionID)
	action.LaunchCommandHint = store.BuildInteractiveResumeCommand(sess.Provider, sess.RepoPath, action.ProviderSessionID)
	return action
}

func sessionActivityTime(sess *store.Session) (time.Time, bool) {
	if sess == nil {
		return time.Time{}, false
	}
	if !sess.LastActivity.IsZero() {
		return sess.LastActivity.UTC(), true
	}
	if !sess.LaunchedAt.IsZero() {
		return sess.LaunchedAt.UTC(), true
	}
	return time.Time{}, false
}

func buildCheckpointAction(repoPath string, maxAge time.Duration, now time.Time) (*ResumeAction, *Checkpoint, []string) {
	dir := checkpointDir(repoPath)
	checkpoints, sawFiles, warnings := loadCheckpoints(dir)
	if len(checkpoints) == 0 {
		if sawFiles {
			action := ResumeAction{
				Target:   TargetCheckpoint,
				Decision: DecisionReject,
				RepoPath: repoPath,
				RepoName: filepath.Base(repoPath),
				Reason:   "no valid checkpoint found",
			}
			return &action, nil, warnings
		}
		return nil, nil, warnings
	}

	checkpoint := checkpoints[len(checkpoints)-1]
	action := ResumeAction{
		Target:     TargetCheckpoint,
		RepoPath:   repoPath,
		RepoName:   filepath.Base(repoPath),
		Checkpoint: checkpoint,
		Decision:   DecisionReject,
		Reason:     "checkpoint is unsafe to resume",
	}
	if err := validateCheckpoint(checkpoint, now, maxAge); err != nil {
		action.Reason = err.Error()
		return &action, checkpoint, warnings
	}

	action.Decision = DecisionRestart
	action.Reason = fmt.Sprintf("restart from checkpoint %s", checkpoint.Timestamp.UTC().Format(time.RFC3339))
	action.CommandHint = fmt.Sprintf("durable-recovery restart --repo %q", repoPath)
	action.LaunchCommandHint = action.CommandHint
	return &action, checkpoint, warnings
}

func buildSystemdUnit(repoPath string) SystemdUnit {
	scanPath := filepath.Dir(repoPath)
	execStart := fmt.Sprintf("durable-recovery serve --scan-path %q", scanPath)
	unit := SystemdUnit{
		Name:        "durable-recovery.service",
		Restart:     "always",
		RestartSec:  10,
		ExecStart:   execStart,
		InstallHint: "install as a user service and enable with: systemctl --user enable --now durable-recovery.service",
	}
	unit.UnitContent = strings.Join([]string{
		"[Unit]",
		"Description=durable-recovery unattended control plane",
		"After=network-online.target",
		"Wants=network-online.target",
		"",
		"[Service]",
		"Type=simple",
		fmt.Sprintf("WorkingDirectory=%s", repoPath),
		fmt.Sprintf("ExecStart=%s", execStart),
		"Restart=always",
		"RestartSec=10",
		"",
		"[Install]",
		"WantedBy=default.target",
	}, "\n")
	return unit
}

func checkpointDir(repoPath string) string {
	return filepath.Join(repoPath, ".durable-recovery", "checkpoints")
}

func loadCheckpoints(dir string) ([]*Checkpoint, bool, []string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, []string{fmt.Sprintf("read checkpoint dir %s: %v", dir, err)}
	}

	var checkpoints []*Checkpoint
	var warnings []string
	sawFiles := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name != checkpointLatestFileName && (!strings.HasPrefix(name, checkpointFilePrefix) || !strings.HasSuffix(name, checkpointFileSuffix)) {
			continue
		}
		sawFiles = true
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("ignored unreadable checkpoint %s: %v", path, err))
			continue
		}
		var cp Checkpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			warnings = append(warnings, fmt.Sprintf("ignored malformed checkpoint %s: %v", path, err))
			continue
		}
		cp.Path = path
		checkpoints = append(checkpoints, &cp)
	}
	sort.SliceStable(checkpoints, func(i, j int) bool {
		if !checkpoints[i].Timestamp.Equal(checkpoints[j].Timestamp) {
			return checkpoints[i].Timestamp.Before(checkpoints[j].Timestamp)
		}
		return checkpoints[i].Path < checkpoints[j].Path
	})
	return checkpoints, sawFiles, warnings
}

func validateCheckpoint(cp *Checkpoint, now time.Time, maxAge time.Duration) error {
	if cp == nil {
		return fmt.Errorf("checkpoint is missing")
	}
	if cp.Timestamp.IsZero() {
		return fmt.Errorf("checkpoint timestamp is missing")
	}
	if cp.Timestamp.After(now.Add(futureSkew)) {
		return fmt.Errorf("checkpoint timestamp is in the future")
	}
	if cp.CyclesCompleted < 0 {
		return fmt.Errorf("checkpoint cycles completed cannot be negative")
	}
	if cp.SpentUSD < 0 {
		return fmt.Errorf("checkpoint spent usd cannot be negative")
	}
	if now.Sub(cp.Timestamp) > maxAge {
		return fmt.Errorf("checkpoint age %s exceeds max restart age %s", now.Sub(cp.Timestamp).Round(time.Second), maxAge)
	}
	return nil
}

func sortActions(actions []ResumeAction) {
	sort.SliceStable(actions, func(i, j int) bool {
		if actions[i].Target != actions[j].Target {
			return actions[i].Target < actions[j].Target
		}
		switch actions[i].Target {
		case TargetSession:
			if ti, tj := actions[i].LastActivity, actions[j].LastActivity; !ti.Equal(tj) {
				return ti.After(tj)
			}
			if actions[i].Provider != actions[j].Provider {
				return actions[i].Provider < actions[j].Provider
			}
			return actions[i].SessionID < actions[j].SessionID
		default:
			if actions[i].Checkpoint != nil && actions[j].Checkpoint != nil {
				if !actions[i].Checkpoint.Timestamp.Equal(actions[j].Checkpoint.Timestamp) {
					return actions[i].Checkpoint.Timestamp.After(actions[j].Checkpoint.Timestamp)
				}
			}
			return actions[i].Decision < actions[j].Decision
		}
	})
}

func uniqueSorted(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
