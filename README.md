# durable-recovery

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
  on-disk JSON snapshots, `$HOME/.claude`'s own session bookkeeping) and
  return a data structure describing what *should* happen. They never spawn
  a process, write a file outside their own state directory, or touch the
  network. You can call them from a cron job, a test, or a dry-run CLI flag
  with zero side effects.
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

## Try it

```console
$ go build ./...
$ go test ./...
$ go run ./example
```

## Status

No tagged releases yet. The API may change before v1.0.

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
