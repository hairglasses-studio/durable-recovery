package powerloss

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// Terminal selects how a resume/restart command is launched.
type Terminal string

const (
	TerminalKitty    Terminal = "kitty"
	TerminalHeadless Terminal = "headless"
)

// PlanOptions bundles ResumeOptions with the (optional) linked-worktree
// cleanup planner. LinkedPlanner defaults to a no-op that reports no
// candidates — a real deployment that tracks linked git worktrees can wire
// its own cleanup planner in here; this fork ships the session/checkpoint
// resume path only, not worktree lifecycle management.
type PlanOptions struct {
	ResumeOptions

	// LinkedPlanner, if set, contributes TargetWorktree cleanup candidates
	// to the plan. Nil means "no worktree cleanup candidates" — the plan
	// still resumes sessions and restarts checkpoints normally.
	LinkedPlanner func(ctx context.Context, repoPath string) ([]ResumeAction, []string, error)
}

// ExecuteOptions configures ExecutePowerLossResume.
type ExecuteOptions struct {
	PlanOptions
	Terminal Terminal

	// SnapshotArtifacts, if set, is called with repoPath before any
	// worktree cleanup executes, so a caller can archive anything worth
	// keeping first. Defaults to nil (no snapshot step) — this fork does
	// not ship a concrete artifact-snapshot implementation; wire in your
	// own if you need one.
	SnapshotArtifacts func(repoPath string) error

	LookPath       func(string) (string, error)
	GUIAvailable   func() bool
	LaunchKitty    func(context.Context, LaunchSpec) error
	LaunchHeadless func(context.Context, LaunchSpec) error
	RemoveWorktree func(ctx context.Context, repoPath, worktreePath string, force bool) error
	PruneWorktrees func(ctx context.Context, repoPath string) error
}

// LaunchSpec is one terminal window to open.
type LaunchSpec struct {
	Target  Target `json:"target"`
	Title   string `json:"title"`
	Workdir string `json:"workdir,omitempty"`
	Command string `json:"command"`
}

// ActionFailure pairs a failed action with its error.
type ActionFailure struct {
	Action ResumeAction `json:"action"`
	Error  string       `json:"error"`
}

// ExecuteResult is the outcome of ExecutePowerLossResume.
type ExecuteResult struct {
	CheckedAt            time.Time       `json:"checked_at"`
	ExecutedAt           time.Time       `json:"executed_at"`
	RepoPath             string          `json:"repo_path"`
	RepoName             string          `json:"repo_name,omitempty"`
	Terminal             Terminal        `json:"terminal"`
	LaunchedWindows      []LaunchSpec    `json:"launched_windows,omitempty"`
	ResumedSessions      []ResumeAction  `json:"resumed_sessions,omitempty"`
	RestartedCheckpoints []ResumeAction  `json:"restarted_checkpoints,omitempty"`
	CleanedWorktrees     []string        `json:"cleaned_worktrees,omitempty"`
	Skipped              []ResumeAction  `json:"skipped,omitempty"`
	Failures             []ActionFailure `json:"failures,omitempty"`
	Warnings             []string        `json:"warnings,omitempty"`
}

// PlanPowerLossResumeFull runs the base session/checkpoint planner and, if
// LinkedPlanner is set, merges in worktree-cleanup candidates too.
func PlanPowerLossResumeFull(ctx context.Context, opts PlanOptions) (ResumePlan, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ResumePlan{}, err
	}
	if strings.TrimSpace(opts.RepoPath) == "" {
		return ResumePlan{}, fmt.Errorf("plan power-loss resume: repo path is required")
	}

	plan, err := PlanPowerLossResume(ctx, opts.ResumeOptions)
	if err != nil {
		return ResumePlan{}, err
	}

	if opts.LinkedPlanner != nil {
		actions, warnings, err := opts.LinkedPlanner(ctx, opts.RepoPath)
		if err != nil {
			return ResumePlan{}, fmt.Errorf("plan power-loss resume linked cleanup: %w", err)
		}
		plan.Actions = append(plan.Actions, actions...)
		plan.Warnings = append(plan.Warnings, warnings...)
	}

	sortActions(plan.Actions)
	plan.Warnings = uniqueSorted(plan.Warnings)
	return plan, nil
}

// ExecutePowerLossResume plans, then carries out, exactly the resume/restart
// (and, if configured, cleanup) actions the plan decided on. Nothing here
// re-derives a decision the plan didn't already make.
func ExecutePowerLossResume(ctx context.Context, opts ExecuteOptions) (ExecuteResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ExecuteResult{}, err
	}
	opts = normalizeExecuteOptions(opts)
	if strings.TrimSpace(opts.RepoPath) == "" {
		return ExecuteResult{}, fmt.Errorf("execute power-loss resume: repo path is required")
	}

	plan, err := PlanPowerLossResumeFull(ctx, opts.PlanOptions)
	if err != nil {
		return ExecuteResult{}, err
	}

	result := ExecuteResult{
		CheckedAt:  plan.CheckedAt,
		ExecutedAt: opts.Now().UTC(),
		RepoPath:   plan.RepoPath,
		RepoName:   plan.RepoName,
		Terminal:   opts.Terminal,
		Warnings:   append([]string(nil), plan.Warnings...),
	}

	if hasLaunchableActions(plan.Actions) {
		if err := validateTerminal(opts); err != nil {
			return result, err
		}
	}

	pruneNeeded := false
	snapshotTaken := false
	for _, action := range plan.Actions {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		switch action.Target {
		case TargetSession:
			executeLaunchAction(ctx, opts, action, DecisionResume, &result, &result.ResumedSessions)
		case TargetCheckpoint:
			executeLaunchAction(ctx, opts, action, DecisionRestart, &result, &result.RestartedCheckpoints)
		case TargetWorktree:
			if action.Decision != DecisionCleanup {
				result.Skipped = append(result.Skipped, action)
				continue
			}
			if !snapshotTaken && opts.SnapshotArtifacts != nil {
				if err := opts.SnapshotArtifacts(opts.RepoPath); err != nil {
					return result, fmt.Errorf("snapshot artifacts before linked cleanup: %w", err)
				}
				snapshotTaken = true
			}
			if err := opts.RemoveWorktree(ctx, opts.RepoPath, action.WorktreePath, action.Force); err != nil {
				result.Failures = append(result.Failures, ActionFailure{Action: action, Error: err.Error()})
				continue
			}
			pruneNeeded = true
			result.CleanedWorktrees = append(result.CleanedWorktrees, action.WorktreePath)
		default:
			result.Skipped = append(result.Skipped, action)
		}
	}

	if pruneNeeded {
		if err := opts.PruneWorktrees(ctx, opts.RepoPath); err != nil {
			result.Warnings = append(result.Warnings, fmt.Sprintf("worktree prune failed: %v", err))
		}
	}
	result.Warnings = uniqueSorted(result.Warnings)
	return result, nil
}

func executeLaunchAction(ctx context.Context, opts ExecuteOptions, action ResumeAction, expected Decision, result *ExecuteResult, completed *[]ResumeAction) {
	if action.Decision != expected {
		result.Skipped = append(result.Skipped, action)
		return
	}
	spec, err := buildLaunchSpec(action)
	if err != nil {
		result.Failures = append(result.Failures, ActionFailure{Action: action, Error: err.Error()})
		return
	}
	if err := launchAction(ctx, opts, spec); err != nil {
		result.Failures = append(result.Failures, ActionFailure{Action: action, Error: err.Error()})
		return
	}
	result.LaunchedWindows = append(result.LaunchedWindows, spec)
	*completed = append(*completed, action)
}

func normalizeExecuteOptions(opts ExecuteOptions) ExecuteOptions {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.MaxSessionAge <= 0 {
		opts.MaxSessionAge = 24 * time.Hour
	}
	if opts.MaxCheckpointAge <= 0 {
		opts.MaxCheckpointAge = 24 * time.Hour
	}
	if opts.Terminal == "" {
		opts.Terminal = TerminalKitty
	}
	if opts.LookPath == nil {
		opts.LookPath = exec.LookPath
	}
	if opts.GUIAvailable == nil {
		opts.GUIAvailable = guiAvailable
	}
	if opts.LaunchKitty == nil {
		opts.LaunchKitty = launchKittyWindow
	}
	if opts.LaunchHeadless == nil {
		opts.LaunchHeadless = launchHeadlessProcess
	}
	if opts.RemoveWorktree == nil {
		opts.RemoveWorktree = removeGitWorktree
	}
	if opts.PruneWorktrees == nil {
		opts.PruneWorktrees = pruneGitWorktrees
	}
	return opts
}

func hasLaunchableActions(actions []ResumeAction) bool {
	for _, action := range actions {
		if action.Target == TargetSession && action.Decision == DecisionResume {
			return true
		}
		if action.Target == TargetCheckpoint && action.Decision == DecisionRestart {
			return true
		}
	}
	return false
}

func validateTerminal(opts ExecuteOptions) error {
	switch opts.Terminal {
	case TerminalKitty:
		if _, err := opts.LookPath("kitty"); err != nil {
			return fmt.Errorf("terminal=kitty requires kitty on PATH: %w", err)
		}
		if !opts.GUIAvailable() {
			return errors.New("terminal=kitty requires DISPLAY or WAYLAND_DISPLAY")
		}
	case TerminalHeadless:
		return nil
	default:
		return fmt.Errorf("unsupported terminal %q", opts.Terminal)
	}
	return nil
}

func buildLaunchSpec(action ResumeAction) (LaunchSpec, error) {
	command := strings.TrimSpace(action.LaunchCommandHint)
	if command == "" {
		command = strings.TrimSpace(action.CommandHint)
	}
	if command == "" {
		return LaunchSpec{}, errors.New("launch command hint unavailable")
	}
	return LaunchSpec{Target: action.Target, Title: windowTitle(action), Workdir: action.RepoPath, Command: command}, nil
}

func windowTitle(action ResumeAction) string {
	repoName := strings.TrimSpace(action.RepoName)
	if repoName == "" {
		repoName = action.RepoPath
	}
	switch action.Target {
	case TargetSession:
		return fmt.Sprintf("resume %s %s %s", repoName, action.Provider, shortID(action.ProviderSessionID))
	case TargetCheckpoint:
		return fmt.Sprintf("restart %s", repoName)
	default:
		return fmt.Sprintf("power-loss %s", repoName)
	}
}

func shortID(value string) string {
	value = strings.TrimSpace(value)
	if len(value) <= 12 {
		return value
	}
	return value[:12]
}

func launchAction(ctx context.Context, opts ExecuteOptions, spec LaunchSpec) error {
	switch opts.Terminal {
	case TerminalKitty:
		return opts.LaunchKitty(ctx, spec)
	case TerminalHeadless:
		return opts.LaunchHeadless(ctx, spec)
	default:
		return fmt.Errorf("unsupported terminal %q", opts.Terminal)
	}
}

func launchKittyWindow(ctx context.Context, spec LaunchSpec) error {
	cmd := exec.CommandContext(ctx, "kitty", "--title", spec.Title, "sh", "-lc", spec.Command)
	cmd.Dir = spec.Workdir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return startDetached(cmd)
}

func launchHeadlessProcess(ctx context.Context, spec LaunchSpec) error {
	cmd := exec.CommandContext(ctx, "sh", "-lc", spec.Command)
	cmd.Dir = spec.Workdir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return startDetached(cmd)
}

func startDetached(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}

func guiAvailable() bool {
	return strings.TrimSpace(os.Getenv("WAYLAND_DISPLAY")) != "" || strings.TrimSpace(os.Getenv("DISPLAY")) != ""
}

// removeGitWorktree is the default RemoveWorktree implementation: a plain
// `git worktree remove [--force] <path>`.
func removeGitWorktree(ctx context.Context, repoPath, worktreePath string, force bool) error {
	args := []string{"-C", repoPath, "worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, worktreePath)
	return exec.CommandContext(ctx, "git", args...).Run()
}

// pruneGitWorktrees is the default PruneWorktrees implementation: a plain
// `git worktree prune`.
func pruneGitWorktrees(ctx context.Context, repoPath string) error {
	return exec.CommandContext(ctx, "git", "-C", repoPath, "worktree", "prune").Run()
}

// LaunchResumeWindow spawns a single resume command in the requested
// terminal, reusing the same detached kitty/headless primitives as the
// executor so ledger-driven bulk resume behaves identically.
func LaunchResumeWindow(ctx context.Context, terminal Terminal, title, workdir, command string) error {
	command = strings.TrimSpace(command)
	if command == "" {
		return errors.New("resume command is empty")
	}
	spec := LaunchSpec{Title: strings.TrimSpace(title), Workdir: strings.TrimSpace(workdir), Command: command}
	switch terminal {
	case TerminalKitty:
		return launchKittyWindow(ctx, spec)
	case TerminalHeadless:
		return launchHeadlessProcess(ctx, spec)
	default:
		return fmt.Errorf("unsupported terminal %q", terminal)
	}
}

// ResumeTerminalAvailable reports whether the given terminal can launch now.
func ResumeTerminalAvailable(terminal Terminal) bool {
	switch terminal {
	case TerminalKitty:
		if _, err := exec.LookPath("kitty"); err != nil {
			return false
		}
		return guiAvailable()
	case TerminalHeadless:
		return true
	default:
		return false
	}
}
