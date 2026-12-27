// Command example wires the packages in this module together end to end:
// it seeds an interrupted session, plans and executes a power-loss resume,
// records a decision through the tamper-evident journal, replays that
// journal under a different simulated autonomy level, runs crash detection
// over a seeded state directory, and prints a lock-file recovery plan.
//
// By default the demo has no side effects outside a temporary directory
// that it prints: the resume launcher is a recorder that prints the command
// it would have run, crash detection reads a state directory inside the
// temporary directory (not $HOME/.claude), and no external program starts.
// The -live flag swaps in the real detached launcher, which runs the resume
// command through "sh -lc".
//
// Run it with: go run ./example
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/hairglasses-studio/durable-recovery/checkpoint"
	"github.com/hairglasses-studio/durable-recovery/crashrecovery"
	"github.com/hairglasses-studio/durable-recovery/journal"
	"github.com/hairglasses-studio/durable-recovery/powerloss"
	"github.com/hairglasses-studio/durable-recovery/store"
)

func main() {
	live := flag.Bool("live", false, "start the real resume command through sh -lc instead of printing it")
	flag.Parse()
	if err := run(context.Background(), os.Stdout, *live); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run executes the demo and writes its report to out. With live false it
// starts no external program and writes only under one temporary directory.
func run(ctx context.Context, out io.Writer, live bool) error {
	workDir, err := os.MkdirTemp("", "durable-recovery-example-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(workDir)

	mode := "dry run: no external program is started"
	if live {
		mode = "live: the resume command is started through sh -lc"
	}
	fmt.Fprintf(out, "mode: %s\n", mode)
	fmt.Fprintf(out, "work dir (removed on exit): %s\n\n", workDir)

	fmt.Fprintln(out, "== 1. power-loss resume: plan + headless execute ==")
	if err := runPowerLossDemo(ctx, out, workDir, live); err != nil {
		return err
	}

	fmt.Fprintln(out)
	fmt.Fprintln(out, "== 2. tamper-evident decision journal + replay ==")
	if err := runDecisionJournalDemo(out, workDir); err != nil {
		return err
	}

	fmt.Fprintln(out)
	fmt.Fprintln(out, "== 3. crash-recovery orchestrator (demo resumer, seeded state dir) ==")
	if err := runCrashRecoveryDemo(ctx, out, workDir); err != nil {
		return err
	}

	fmt.Fprintln(out)
	fmt.Fprintln(out, "== 4. checkpoint primitives (phase, cost ledger, lock scan) ==")
	return runCheckpointDemo(out, workDir)
}

func runPowerLossDemo(ctx context.Context, out io.Writer, workDir string, live bool) error {
	st := store.NewMemStore()
	repoPath := filepath.Join(workDir, "repo")
	if err := os.MkdirAll(repoPath, 0o755); err != nil {
		return err
	}

	interrupted := &store.Session{
		ID:                "sess-1",
		Provider:          store.ProviderClaude,
		ProviderSessionID: "claude-session-abc123",
		RepoPath:          repoPath,
		RepoName:          "repo",
		Status:            store.StatusInterrupted,
		LaunchedAt:        time.Now().Add(-30 * time.Minute),
		LastActivity:      time.Now().Add(-10 * time.Minute),
	}
	if err := st.SaveSession(ctx, interrupted); err != nil {
		return err
	}

	plan, err := powerloss.PlanPowerLossResume(ctx, powerloss.ResumeOptions{RepoPath: repoPath, Store: st})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "plan: %d action(s) for %s\n", len(plan.Actions), plan.RepoName)
	for _, a := range plan.Actions {
		fmt.Fprintf(out, "  - target=%s decision=%s reason=%q\n", a.Target, a.Decision, a.Reason)
	}

	opts := powerloss.ExecuteOptions{
		PlanOptions: powerloss.PlanOptions{ResumeOptions: powerloss.ResumeOptions{RepoPath: repoPath, Store: st}},
		Terminal:    powerloss.TerminalHeadless,
	}
	if !live {
		opts.LaunchHeadless = func(_ context.Context, spec powerloss.LaunchSpec) error {
			fmt.Fprintf(out, "  [not started] would run in the repo dir: %s\n", spec.Command)
			return nil
		}
	}
	result, err := powerloss.ExecutePowerLossResume(ctx, opts)
	if err != nil {
		return err
	}
	verb := "recorded"
	if live {
		verb = "launched"
	}
	fmt.Fprintf(out, "executed: %d resumed session(s), %d %s window(s)\n", len(result.ResumedSessions), len(result.LaunchedWindows), verb)
	return nil
}

func runDecisionJournalDemo(out io.Writer, workDir string) error {
	journalPath := filepath.Join(workDir, "decision_journal.jsonl")
	j, err := journal.NewDecisionJournal(journalPath)
	if err != nil {
		return err
	}
	log := journal.NewDecisionLog(journal.LevelAutoRecover)
	log.SetJournal(j)

	decision := journal.AutonomousDecision{
		ID:            "restart-sess-1",
		Category:      journal.DecisionRestart,
		RequiredLevel: journal.LevelAutoRecover,
		Rationale:     "transient error: connection reset",
		Action:        "auto-restart session with same parameters",
		SessionID:     "sess-1",
		RepoName:      "repo",
	}
	allowed := log.Propose(decision)
	fmt.Fprintf(out, "propose at level=%s: allowed=%v\n", log.Level(), allowed)
	log.RecordOutcome(decision.ID, journal.DecisionOutcome{EvaluatedAt: time.Now(), Success: true, Details: "relaunched as sess-2"})

	if brokenAt, err := j.VerifyChain(); err != nil {
		fmt.Fprintf(out, "journal integrity check FAILED at entry %d: %v\n", brokenAt, err)
	} else {
		fmt.Fprintln(out, "journal integrity check passed (hash chain intact)")
	}

	observeLevel := journal.LevelObserve
	replay := j.Replay(journal.ReplayConfig{SimulatedLevel: &observeLevel})
	fmt.Fprintln(out, journal.FormatReplayResult(replay))
	return nil
}

func runCrashRecoveryDemo(ctx context.Context, out io.Writer, workDir string) error {
	stateDir := filepath.Join(workDir, "claude-state")
	sessionsDir := filepath.Join(stateDir, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		return err
	}
	deadSession := `{"pid":0,"sessionId":"demo-dead-1","cwd":` + strconv.Quote(filepath.Join(workDir, "repo")) +
		`,"startedAt":` + strconv.FormatInt(time.Now().UnixMilli(), 10) + `}`
	if err := os.WriteFile(filepath.Join(sessionsDir, "demo-dead-1.json"), []byte(deadSession), 0o644); err != nil {
		return err
	}

	st := store.NewMemStore()
	resumer := crashrecovery.NewDemoResumer(st)
	orch := crashrecovery.NewOrchestrator(resumer, st)
	orch.StateDir = stateDir
	orch.OnEvent = func(kind string, data map[string]any) {
		fmt.Fprintf(out, "  event: %s %v\n", kind, data)
	}

	plan, err := orch.DetectCrash(ctx, 24*time.Hour, 1)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "crash detection: severity=%s dead=%d alive=%d\n", plan.Severity, plan.DeadCount, plan.AliveCount)
	return nil
}

func runCheckpointDemo(out io.Writer, workDir string) error {
	phase := checkpoint.NewPhaseCheckpoint(filepath.Join(workDir, "phase.json"))
	if err := phase.WriteIterationPhase("planning"); err != nil {
		return err
	}
	cycle, err := phase.IncrementCycleCounter()
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "phase=%s cycle=%d\n", phase.ReadIterationPhase(), cycle)

	ledger := checkpoint.NewCostLedger()
	ledger.Record("sess-1", 0.42, "claude")
	ledger.Record("sess-1", 0.13, "claude")
	fmt.Fprintf(out, "cost ledger total for sess-1: $%.2f\n", ledger.TotalForSession("sess-1"))

	lockPlan, err := checkpoint.PlanStaleLockFileRecovery(workDir, time.Hour)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "lock recovery plan: %d candidate(s), %d skipped\n", lockPlan.CandidateCount, lockPlan.SkippedCount)
	return nil
}
