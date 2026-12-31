# durable-recovery

> **Maintenance has ended.** The source and documentation remain available for existing Go imports and reference. No further releases or fixes are planned.

[![ci](https://github.com/hairglasses-studio/durable-recovery/actions/workflows/ci.yml/badge.svg)](https://github.com/hairglasses-studio/durable-recovery/actions/workflows/ci.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/hairglasses-studio/durable-recovery.svg)](https://pkg.go.dev/github.com/hairglasses-studio/durable-recovery) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A small, dependency-light Go module for **deterministic crash-recovery
planning, power-loss résumé, and a tamper-evident autonomy decision
journal** — the kind of machinery a long-running, unattended agent
supervisor needs so a killed process, a rebooted host, or a network drop
never means silently losing track of in-flight work.

The core idea, and the thing worth actually reading this repo for, is the
**plan/execute split**:

- **Planners are pure.** `powerloss.PlanPowerLossResume`,
  `crashrecovery.Orchestrator.DetectCrash`, and
  `crashrecovery.Planner.RebuildGraph` only read persisted state (a `Store`,
  on-disk JSON snapshots, `$HOME/.claude`'s own session bookkeeping, or the
  directory in `Orchestrator.StateDir` when set) and
  return a data structure describing what *should* happen. They write no
  files and start no long-lived process. The one process they start is
  `DetectCrash` running short-lived read-only `git` queries
  (`crashrecovery/detect.go`, `exec.CommandContext(..., "git", ...)`), so it
  needs `git` on `PATH` and a readable repository. File writes live elsewhere,
  in `RecoveryCheckpoint.Snapshot`. You can call the planners from a cron job,
  a test, or a dry-run CLI flag without changing anything on disk.
- **Executors are bounded.** `powerloss.ExecutePowerLossResume` and
  `crashrecovery.Orchestrator.ExecuteRecovery` take a plan that was already
  computed and carry out *exactly* those actions — nothing more. They don't
  re-derive policy; if an action isn't in the plan, it doesn't happen.
- **Every autonomous decision is journaled before it executes.** The
  `journal` package gates actions behind an `AutonomyLevel` and an optional
  confidence threshold, and appends every proposal — approved, denied, or
  escalated — to an append-only, SHA-256 hash-chained log. `VerifyChain`
  recomputes the chain and will tell you exactly which entry was corrupted
  or edited out of band. `Replay` re-evaluates the whole history under a
  different simulated autonomy level or threshold ("what would we have done
  if we'd been more conservative last week?") without touching the journal
  or executing anything.

## Quickstart

From a fresh clone, with Go installed:

```sh
git clone https://github.com/hairglasses-studio/durable-recovery
cd durable-recovery
go run ./example
```

The default run has no side effects. It starts no external program, makes no
network call, and does not read `$HOME/.claude`. It writes only under one
temporary directory, which it prints at the top and removes on exit.

Output from a real run (the directory name and the timestamp differ per run):

```text
mode: dry run: no external program is started
work dir (removed on exit): /tmp/durable-recovery-example-NNNNNNNNNN

== 1. power-loss resume: plan + headless execute ==
plan: 1 action(s) for repo
  - target=session decision=resume reason="resume interrupted session from 2026-12-27T03:49:31Z"
  [not started] would run in the repo dir: cd '/tmp/durable-recovery-example-NNNNNNNNNN/repo' && 'claude' '--resume' 'claude-session-abc123'
executed: 1 resumed session(s), 1 recorded window(s)

== 2. tamper-evident decision journal + replay ==
propose at level=auto_recover: allowed=true
journal integrity check passed (hash chain intact)
replay: 2 entries, 2 changed, 2 execution-delta, level=observe threshold=0.70

== 3. crash-recovery orchestrator (demo resumer, seeded state dir) ==
crash detection: severity=minor dead=1 alive=0

== 4. checkpoint primitives (phase, cost ledger, lock scan) ==
phase=planning cycle=1
cost ledger total for sess-1: $0.55
lock recovery plan: 0 candidate(s), 0 skipped
```

How the default run stays inert:

- Step 1 replaces the headless launcher (`ExecuteOptions.LaunchHeadless`)
  with a function that prints the resume command instead of running it.
- Step 3 points `Orchestrator.StateDir` at a seeded directory inside the
  temporary directory, so crash detection never reads `$HOME/.claude`. The
  seeded session lives in a non-git directory, so no `git` query runs.

`TestDefaultDemoStartsNoExternalProgram` (`example/main_test.go`) runs this
path with `PATH` holding only fake `sh`, `claude`, `git` and `kitty`
programs that log their start, and a `HOME` holding decoy session files. It
fails if any fake starts or a decoy is read. `TestLiveFlagStartsResumeCommand`
shows the same fakes do record a start when `-live` is set.

`go run ./example -live` is the opt-in real mode: step 1 then starts a
detached `sh -lc` that runs `claude --resume claude-session-abc123` in the
temporary directory (`powerloss/execute.go`, `launchHeadlessProcess`).
Without a matching session that command has nothing to resume. Run it only
on a machine where starting that command is acceptable.

The checks are `go build ./...` and `go test ./...` (`./ci.sh` adds
`go vet`).

## How it works

```mermaid
flowchart LR
    S[("store.Store: sessions")] --> P["powerloss.PlanPowerLossResume (pure)"]
    C[(".durable-recovery/checkpoints/*.json")] --> P
    P --> PL["ResumePlan: resume / restart / reject + reason"]
    PL --> X["ExecutePowerLossResume: only resume and restart actions"]
    X --> W["detached kitty or headless process"]
    D["journal.DecisionLog.Propose"] --> J[("DecisionJournal: SHA-256 chain, JSONL")]
    J --> V["VerifyChain / Replay (read-only)"]
    A["crashrecovery.AutoRecovery"] --> D
```

Recovery is split into a pure planner and a bounded executor.
`PlanPowerLossResume` (`powerloss/plan.go`) reads sessions from a
`store.Store` and checkpoint JSON from `<repo>/.durable-recovery/checkpoints`,
and returns a sorted `ResumePlan`. Each candidate becomes `resume`,
`restart` or `reject` with a reason: a session is rejected when its
timestamp is missing or in the future, when it is older than
`MaxSessionAge` (24h by default), or when its provider or provider session
id is missing or not on the `store.ResumeSafe` allow-list. A malformed
checkpoint is ignored with a warning, and the newest remaining one must
pass `validateCheckpoint` (age, non-negative cycles and spend).
`ExecutePowerLossResume` (`powerloss/execute.go`) re-plans and launches only
`resume` and `restart` actions; everything else lands in `Skipped`, launch
errors land in `Failures` without stopping the rest, and a missing kitty or
display is refused before anything starts.

Autonomous actions go through `journal.DecisionLog.Propose`
(`journal/decision.go`): allowed only when the autonomy level is at least the
decision required level and any confidence is at or above the threshold
(0.7 by default). Every verdict, allowed or not, is appended to the
`DecisionJournal` (`journal/decision_journal.go`), whose entry hash covers
the sequence, time, previous hash and decision. `AttachOutcome` appends a
follow-up entry instead of editing one, `VerifyChain` returns the first
broken index, and opening a journal file verifies the chain and returns an
error if it is broken. `crashrecovery.AutoRecovery`
(`crashrecovery/autorecovery.go`) restarts only on transient errors, at most
`MaxRetries` (3) times per session with a cooldown that backs off, and only
when the gate allows it.

## Use the crash-recovery planner

From the directory containing your application’s `go.mod`, add the planner package:

```sh
go get github.com/hairglasses-studio/durable-recovery/crashrecovery
```

```go
import "github.com/hairglasses-studio/durable-recovery/crashrecovery"
```

Create a planner that looks for snapshots and its recovery journal under `./state`:

```go
cfg := crashrecovery.DefaultPlannerConfig(".", "state")
planner := crashrecovery.NewPlanner(cfg)
```

## What's in here

| Package         | What it does |
|------------------|--------------|
| `store`          | Minimal, single-tenant session/recovery data model + `Store` interface + an in-memory implementation. |
| `journal`        | `AutonomyLevel` + `DecisionLog` (propose/gate), `DecisionJournal` (hash-chained append-only log with `VerifyChain`), and `Replay`/`ReplayDiff`/`ReplaySummary`. |
| `checkpoint`     | Git-commit checkpoints (with a secret-exclusion pathspec list), a phase/cycle scratchpad, a per-session cost ledger, a stale-lock-file detector, and an append-only resume ledger. |
| `crashrecovery`  | Detects dead CLI sessions from a CLI's own on-disk session state, builds a prioritized recovery plan, rebuilds a session graph from snapshots after a restart, and (optionally) executes recovery through a small `SessionResumer` interface. Also ships `AutoRecovery`, a transient-error auto-restart handler gated through the same decision journal. |
| `powerloss`      | The deterministic power-loss-resume planner and its bounded terminal-launching executor (kitty or headless). |
| `example`        | A runnable end-to-end demo (`go run ./example`) wiring all of the above together. |

## Why the `SessionResumer` interface instead of a real launcher

This module deliberately does not ship a concrete "spawn `claude`/`codex`/
`gemini` as a subprocess and track its lifecycle" implementation — that's a
much bigger, more opinionated piece of machinery (provider quirks, streaming
output parsing, budget tracking, etc.) that doesn't belong in a
recovery-planning library. Instead, `crashrecovery.SessionResumer` is a
3-method interface:

```go
type SessionResumer interface {
    Resume(ctx context.Context, repoPath string, provider store.Provider, providerSessionID, prompt string) (*store.Session, error)
    Launch(ctx context.Context, opts LaunchOptions) (*store.Session, error)
    List(repoPath string) []*store.Session
}
```

`crashrecovery.DemoResumer` is an in-memory implementation used by the
example and tests: it records a new `Session` row in the attached `Store`
instead of actually spawning anything. Wire your own implementation in for
a real deployment.

The power-loss executor takes a different approach for the same reason:
resuming a session or restarting a checkpoint just means opening a terminal
window (kitty or a detached headless process) running the resume command
the plan already computed — no `Manager` dependency needed at all.

## What was deliberately left out

- **Multi-tenancy.** Every type here (`Session`, `ListOpts`, `RecoveryOp`,
  `CostEntry`, ...) has no tenant field. This is a single-tenant fork.
- **Linked-worktree cleanup.** The power-loss executor exposes an optional
  `LinkedPlanner` hook on `powerloss.PlanOptions` for a caller who tracks
  linked git worktrees to contribute `TargetWorktree` cleanup candidates;
  it defaults to nil (no cleanup candidates). Session-resume and
  checkpoint-restart work fully without it.
- **Artifact snapshotting before cleanup.** `ExecuteOptions.SnapshotArtifacts`
  is an optional `func(repoPath string) error` hook, called before any
  worktree cleanup executes. It defaults to `nil` (no snapshot step) —
  bring your own implementation if you need one.
- **A full "autonomous decision engine."** `journal.DecisionLog` is a
  small, honest gate (autonomy level + confidence threshold), not a bandit
  router or prompt-evolution system. It's a self-contained reconstruction
  of the propose/journal/replay *pattern*, built for this fork rather than
  copied byte-for-byte from a larger system — see below.

## Provenance note

This module was extracted from a much larger private monorepo's session
manager, where a small crash-recovery/checkpoint/journal cluster lived
alongside 800+ unrelated files. Extracting it meant lifting specific files
rather than importing the package (importing would have pulled in the
whole closure). Most of the cluster — the git checkpoint, phase
scratchpad, cost ledger, stale-lock detector, resume ledger, power-loss
planner, and crash-detection/recovery-graph logic — ports cleanly with only
its `Session`/`Store`/`Provider` types brought over locally and tenant
fields stripped.

One piece did not: the original decision-journal component's
`AutonomousDecision` type was defined inside a ~1,700-line autonomy engine
(bandit-style routing, prompt-evolution bookkeeping, a separate SHA-256
audit-record type) that has nothing to do with crash recovery. Rather than
drag that engine along for one struct, `journal` is a from-scratch, minimal
reconstruction of the same idea — propose against an autonomy level,
journal every verdict, replay under a different simulated policy — with
its own (smaller) `AutonomousDecision` type and a genuine SHA-256 hash
chain for tamper evidence. It captures the mechanism faithfully; it is not
a line-for-line port.

## Guarantees and non-goals

Each guarantee names the test that proves it.

- A recent interrupted session becomes a `resume` action:
  `TestPlanPowerLossResumeResumesInterruptedSession` (`powerloss/plan_test.go`).
- A session older than `MaxSessionAge` is rejected, not resumed:
  `TestPlanPowerLossResumeRejectsStaleSession`.
- The executor launches the plan resume actions:
  `TestExecutePowerLossResumeHeadless`.
- The gate denies a decision above the current autonomy level and escalates
  a low-confidence one: `TestDecisionLogProposeGatesOnLevel`,
  `TestDecisionLogEscalatesLowConfidence` (`journal/decision_journal_test.go`).
- The journal chain verifies after append and after reload from disk, and a
  file whose hash does not match is rejected at open:
  `TestDecisionJournalAppendAndChain`, `TestDecisionJournalDetectsTampering`.
- Replay under a lower autonomy level changes the verdict without executing
  anything: `TestReplayAtLowerLevelDeniesPreviouslyExecuted`.
- Replay is deterministic: a journal reloaded from disk replays to an
  identical result on every run, for six configurations, and a replay leaves
  the journal file unchanged: `TestReplayIsDeterministic`,
  `TestReplayDoesNotChangeJournal` (`journal/replay_proof_test.go`).
- Editing one field of a stored entry without recomputing its hash, or
  removing an entry from the middle of the file, is rejected when the journal
  is opened, and the error names the entry: `TestJournalDetectsEditedEntry`,
  `TestJournalDetectsRemovedMiddleEntry`.
- Auto-restart happens on a transient error and is journaled as a proposal
  plus an outcome entry, and a non-transient error is not restarted:
  `TestAutoRecoveryRestartsOnTransientError`,
  `TestAutoRecoverySkipsNonTransientError` (`crashrecovery/autorecovery_test.go`).
- Non-goal: no exactly-once guarantee for side effects. The executor holds no
  state between runs, so running it twice launches the resume command twice;
  de-duplicating resumed work is the caller job.
- Non-goal: the journal is tamper-evident, not tamper-proof. Anyone who
  rewrites the whole file and recomputes every hash passes `VerifyChain`, and
  a failed file write in `Append` is not reported to the caller. Removing the
  last entries from the end of the file is not detected either, because the
  shorter chain still verifies (`TestJournalDoesNotDetectTailTruncation`
  records this). A line that is not valid JSON is skipped on load.

Behaviour without a dedicated test (read from the code, not proven by a test):

- The planners write no files and start only the read-only `git` queries
  described above.
- `AutoRecovery` stops after `MaxRetries` (3) and backs off between tries;
  the tests above cover only the transient and non-transient cases.
- `Orchestrator.ExecuteRecovery` and `VerifyRecovery` have no test.

## Where this fits

Long-running agent jobs die: a host reboots, a process is killed, an API
call fails. This module is the part that decides, from persisted state and
without side effects, what to resume or restart and what to leave alone,
and keeps an auditable record of what an autonomous supervisor chose to do.
It pairs with [leasequeue](https://github.com/hairglasses-studio/leasequeue)
(who owns a unit of work, with fencing, so a stale worker cannot commit),
[worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate)
(the working copy a resumed agent returns to) and
[agent-consensus](https://github.com/hairglasses-studio/agent-consensus)
(quorum before a consequential action).

## Status

Latest release is v0.1.0. The API may change before v1.0.

## How it was built

The owner designed this module and directed AI coding agents to write most
of the code. One commit in the visible history carries an AI co-author
trailer. A change is gated by the checks in `.github/workflows/go.yml`:
`gofmt -l .` must print nothing, then `go vet ./...`,
`go test -race -count=1 ./...` and `govulncheck ./...`. `./ci.sh` runs `go
vet` and `go test` locally.

## Related

Part of a set of small Go packages for running fleets of coding agents:

- [mcp-gateway](https://github.com/hairglasses-studio/mcp-gateway): JSON-RPC reverse proxy for MCP servers
- [hook-runner](https://github.com/hairglasses-studio/hook-runner): governed hook execution for agent tool use
- [agent-patterns](https://github.com/hairglasses-studio/agent-patterns): multi-agent coordination primitives
- [leasequeue](https://github.com/hairglasses-studio/leasequeue): crash-safe work leases with fencing tokens
- [worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate): git worktrees for parallel agents
- [agentloop](https://github.com/hairglasses-studio/agentloop): guarded control loop with budget enforcement
- [agent-consensus](https://github.com/hairglasses-studio/agent-consensus): quorum before an agent acts
- [provider-quota](https://github.com/hairglasses-studio/provider-quota): LLM rate-limit headroom signal
- [provider-shim](https://github.com/hairglasses-studio/provider-shim): one interface over the Claude, Codex and Gemini CLIs
- [browserctl](https://github.com/hairglasses-studio/browserctl): Chrome DevTools Protocol reliability facade
- [syspressure](https://github.com/hairglasses-studio/syspressure): system pressure classifier

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as described in [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE).
