// Package store defines the minimal session/recovery data model shared by
// the durable-recovery planners and executors. It is a deliberately small,
// tenant-free subset of a much larger session-manager's type system — only
// the fields the crash-recovery, power-loss-resume, and decision-journal
// packages actually read or write.
package store

import (
	"context"
	"strings"
	"sync"
	"time"
)

// Provider identifies which agentic CLI backend a session runs. Only the
// providers referenced by the resume-command builder are enumerated; add
// more as needed — the recovery logic itself is provider-agnostic.
type Provider string

const (
	ProviderClaude Provider = "claude"
	ProviderGemini Provider = "gemini"
	ProviderCodex  Provider = "codex"
	ProviderCrush  Provider = "crush"
	ProviderGoose  Provider = "goose"
	ProviderAmp    Provider = "amp"
	ProviderA2A    Provider = "a2a" // remote peer sessions; never safe to shell-resume locally
)

// NormalizeProvider trims/lowercases a provider string. Real deployments
// often need alias resolution (e.g. "openai" -> "codex"); that mapping is
// intentionally left to the caller since it is deployment-specific.
func NormalizeProvider(p Provider) Provider {
	return Provider(strings.ToLower(strings.TrimSpace(string(p))))
}

// SessionStatus is the lifecycle state of a managed CLI session.
type SessionStatus string

const (
	StatusLaunching   SessionStatus = "launching"
	StatusRunning     SessionStatus = "running"
	StatusCompleted   SessionStatus = "completed"
	StatusStopped     SessionStatus = "stopped"
	StatusErrored     SessionStatus = "errored"
	StatusInterrupted SessionStatus = "interrupted" // process gone after a restart; rehydrated from Store
)

// IsTerminal reports whether the status represents a finished session.
func (s SessionStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusErrored || s == StatusStopped || s == StatusInterrupted
}

// Session is a managed headless CLI session. Concurrency-sensitive fields
// are guarded by an embedded mutex — callers must Lock/Unlock around direct
// field access, matching the pattern used by the planners in this module.
type Session struct {
	ID                string
	Provider          Provider
	ProviderSessionID string
	RepoPath          string
	RepoName          string
	Status            SessionStatus
	Prompt            string
	Model             string
	TeamName          string
	BudgetUSD         float64
	SpentUSD          float64
	MaxTurns          int
	Error             string
	ExitReason        string
	Pid               int
	LaunchedAt        time.Time
	LastActivity      time.Time

	mu sync.Mutex
}

// Lock locks the session for external callers (mirrors sync.Locker).
func (s *Session) Lock() { s.mu.Lock() }

// Unlock unlocks the session.
func (s *Session) Unlock() { s.mu.Unlock() }

// Clone returns a shallow copy safe to read without holding the lock. It
// copies fields explicitly (rather than dereferencing s) so the embedded
// mutex is never copied by value.
func (s *Session) Clone() *Session {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return &Session{
		ID:                s.ID,
		Provider:          s.Provider,
		ProviderSessionID: s.ProviderSessionID,
		RepoPath:          s.RepoPath,
		RepoName:          s.RepoName,
		Status:            s.Status,
		Prompt:            s.Prompt,
		Model:             s.Model,
		TeamName:          s.TeamName,
		BudgetUSD:         s.BudgetUSD,
		SpentUSD:          s.SpentUSD,
		MaxTurns:          s.MaxTurns,
		Error:             s.Error,
		ExitReason:        s.ExitReason,
		Pid:               s.Pid,
		LaunchedAt:        s.LaunchedAt,
		LastActivity:      s.LastActivity,
	}
}

// ListOpts filters Store.ListSessions. Deliberately has no tenant field —
// this fork is single-tenant by design.
type ListOpts struct {
	RepoPath string
	RepoName string
	Status   SessionStatus
	Limit    int
	Since    time.Time
	Until    time.Time
}

// RecoveryOpStatus is the lifecycle state of a crash-recovery operation.
type RecoveryOpStatus string

const (
	RecoveryOpDetected  RecoveryOpStatus = "detected"
	RecoveryOpExecuting RecoveryOpStatus = "executing"
	RecoveryOpCompleted RecoveryOpStatus = "completed"
	RecoveryOpFailed    RecoveryOpStatus = "failed"
	RecoveryOpAborted   RecoveryOpStatus = "aborted"
)

// RecoveryOp represents a single crash-detection-and-recovery run.
type RecoveryOp struct {
	ID            string
	Severity      string
	Status        RecoveryOpStatus
	TotalSessions int
	AliveCount    int
	DeadCount     int
	ResumedCount  int
	FailedCount   int
	BudgetCapUSD  float64
	TriggerSource string
	ErrorMsg      string
	DetectedAt    time.Time
	StartedAt     *time.Time
	CompletedAt   *time.Time
}

// RecoveryActionStatus is the state of a single session-resume attempt.
type RecoveryActionStatus string

const (
	ActionPending   RecoveryActionStatus = "pending"
	ActionExecuting RecoveryActionStatus = "executing"
	ActionSucceeded RecoveryActionStatus = "succeeded"
	ActionFailed    RecoveryActionStatus = "failed"
	ActionSkipped   RecoveryActionStatus = "skipped"
)

// RecoveryAction represents one session-resume attempt within a RecoveryOp.
type RecoveryAction struct {
	ID              string
	RecoveryOpID    string
	ClaudeSessionID string
	ResumedAs       string
	RepoPath        string
	RepoName        string
	Priority        int
	Status          RecoveryActionStatus
	ErrorMsg        string
	CreatedAt       time.Time
	StartedAt       *time.Time
	CompletedAt     *time.Time
}

// RecoveryOpFilter controls ListRecoveryOps filtering.
type RecoveryOpFilter struct {
	Status RecoveryOpStatus
	Since  time.Time
	Limit  int
}

// ErrSessionNotFound is returned by GetSession when the id is unknown.
var ErrSessionNotFound = &notFoundError{"session not found"}

// ErrRecoveryOpNotFound is returned by GetRecoveryOp when the id is unknown.
var ErrRecoveryOpNotFound = &notFoundError{"recovery op not found"}

type notFoundError struct{ msg string }

func (e *notFoundError) Error() string { return e.msg }

// Store is the persistence interface the planners and executors in this
// module depend on. It is intentionally small — a byte-for-byte lift of the
// upstream Store interface pulled in tenant CRUD, cost-ledger aggregation,
// and loop-run tracking that nothing in this fork needs; those were cut.
type Store interface {
	SaveSession(ctx context.Context, s *Session) error
	GetSession(ctx context.Context, id string) (*Session, error)
	ListSessions(ctx context.Context, opts ListOpts) ([]*Session, error)
	UpdateSessionStatus(ctx context.Context, id string, status SessionStatus) error

	SaveRecoveryOp(ctx context.Context, op *RecoveryOp) error
	GetRecoveryOp(ctx context.Context, id string) (*RecoveryOp, error)
	ListRecoveryOps(ctx context.Context, filter RecoveryOpFilter) ([]*RecoveryOp, error)

	SaveRecoveryAction(ctx context.Context, action *RecoveryAction) error
	UpdateRecoveryActionStatus(ctx context.Context, id string, status RecoveryActionStatus, errMsg string) error
}
