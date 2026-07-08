// Command example wires every package in this module together end to end:
// it seeds an interrupted session, plans and executes a power-loss resume
// in headless mode, records a decision through the tamper-evident journal,
// replays that journal under a different simulated autonomy level, and
// prints a lock-file recovery plan.
//
// Run it with: go run ./example
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/hairglasses-studio/durable-recovery/checkpoint"
	"github.com/hairglasses-studio/durable-recovery/crashrecovery"
	"github.com/hairglasses-studio/durable-recovery/journal"
	"github.com/hairglasses-studio/durable-recovery/powerloss"
	"github.com/hairglasses-studio/durable-recovery/store"
)

func main() {
	ctx := context.Background()
	workDir, err := os.MkdirTemp("", "durable-recovery-example-*")
	if err != nil {
		fatal(err)
	}
	defer os.RemoveAll(workDir)

	fmt.Println("== 1. power-loss resume: plan + headless execute ==")
	runPowerLossDemo(ctx, workDir)

	fmt.Println()
	fmt.Println("== 2. tamper-evident decision journal + replay ==")
	runDecisionJournalDemo(workDir)

	fmt.Println()
	fmt.Println("== 3. crash-recovery orchestrator (demo resumer) ==")
	runCrashRecoveryDemo(ctx)

	fmt.Println()
	fmt.Println("== 4. checkpoint primitives (phase, cost ledger, lock scan) ==")
	runCheckpointDemo(workDir)
}

func runPowerLossDemo(ctx context.Context, workDir string) {
	st := store.NewMemStore()
	repoPath := filepath.Join(workDir, "repo")
	_ = os.MkdirAll(repoPath, 0o755)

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
		fatal(err)
	}

	plan, err := powerloss.PlanPowerLossResume(ctx, powerloss.ResumeOptions{RepoPath: repoPath, Store: st})
	if err != nil {
		fatal(err)
	}
	fmt.Printf("plan: %d action(s) for %s\n", len(plan.Actions), plan.RepoName)
	for _, a := range plan.Actions {
		fmt.Printf("  - target=%s decision=%s reason=%q\n", a.Target, a.Decision, a.Reason)
	}

	result, err := powerloss.ExecutePowerLossResume(ctx, powerloss.ExecuteOptions{
		PlanOptions: powerloss.PlanOptions{ResumeOptions: powerloss.ResumeOptions{RepoPath: repoPath, Store: st}},
		Terminal:    powerloss.TerminalHeadless,
	})
	if err != nil {
		fatal(err)
	}
	fmt.Printf("executed: %d resumed session(s), %d launched window(s)\n", len(result.ResumedSessions), len(result.LaunchedWindows))
}

func runDecisionJournalDemo(workDir string) {
	journalPath := filepath.Join(workDir, "decision_journal.jsonl")
	j, err := journal.NewDecisionJournal(journalPath)
	if err != nil {
		fatal(err)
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
	fmt.Printf("propose at level=%s: allowed=%v\n", log.Level(), allowed)
	log.RecordOutcome(decision.ID, journal.DecisionOutcome{EvaluatedAt: time.Now(), Success: true, Details: "relaunched as sess-2"})

	if brokenAt, err := j.VerifyChain(); err != nil {
		fmt.Printf("journal integrity check FAILED at entry %d: %v\n", brokenAt, err)
	} else {
		fmt.Println("journal integrity check passed (hash chain intact)")
	}

	observeLevel := journal.LevelObserve
	replay := j.Replay(journal.ReplayConfig{SimulatedLevel: &observeLevel})
	fmt.Println(journal.FormatReplayResult(replay))
}

func runCrashRecoveryDemo(ctx context.Context) {
	st := store.NewMemStore()
	resumer := crashrecovery.NewDemoResumer(st)
	orch := crashrecovery.NewOrchestrator(resumer, st)
	orch.OnEvent = func(kind string, data map[string]any) {
		fmt.Printf("  event: %s %v\n", kind, data)
	}

	plan, err := orch.DetectCrash(ctx, 24*time.Hour, 1)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("crash detection: severity=%s dead=%d alive=%d\n", plan.Severity, plan.DeadCount, plan.AliveCount)
}

func runCheckpointDemo(workDir string) {
	phase := checkpoint.NewPhaseCheckpoint(filepath.Join(workDir, "phase.json"))
	_ = phase.WriteIterationPhase("planning")
	cycle, _ := phase.IncrementCycleCounter()
	fmt.Printf("phase=%s cycle=%d\n", phase.ReadIterationPhase(), cycle)

	ledger := checkpoint.NewCostLedger()
	ledger.Record("sess-1", 0.42, "claude")
	ledger.Record("sess-1", 0.13, "claude")
	fmt.Printf("cost ledger total for sess-1: $%.2f\n", ledger.TotalForSession("sess-1"))

	lockPlan, err := checkpoint.PlanStaleLockFileRecovery(workDir, time.Hour)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("lock recovery plan: %d candidate(s), %d skipped\n", lockPlan.CandidateCount, lockPlan.SkippedCount)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
