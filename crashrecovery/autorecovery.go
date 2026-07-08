package crashrecovery

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/hairglasses-studio/durable-recovery/journal"
	"github.com/hairglasses-studio/durable-recovery/store"
)

// TransientErrorPatterns are error strings that indicate a retryable
// failure. "signal: killed" is included because a bounded-timeout escalation
// (SIGTERM -> SIGKILL) or transient memory pressure can kill an otherwise
// healthy run; retrying with backoff often succeeds.
var TransientErrorPatterns = []string{
	"connection reset",
	"timeout",
	"rate limit",
	"429",
	"503",
	"502",
	"ECONNREFUSED",
	"ECONNRESET",
	"ETIMEDOUT",
	"overloaded",
	"temporary failure",
	"internal server error",
	"signal: killed",
}

// NonTransientErrorPatterns are errors that should never be retried. Quota
// exhaustion and context-length limits indicate structural problems that
// backoff won't fix.
var NonTransientErrorPatterns = []string{
	"quota exhausted",
	"context_length_exceeded",
	"budget exceeded",
}

// AutoRecoveryConfig configures automatic session-restart behavior.
type AutoRecoveryConfig struct {
	MaxRetries     int           // max consecutive auto-restarts (default 3)
	CooldownPeriod time.Duration // minimum time between retries (default 30s)
	BackoffFactor  float64       // exponential backoff multiplier (default 2.0)
}

// DefaultAutoRecoveryConfig returns the default recovery configuration.
func DefaultAutoRecoveryConfig() AutoRecoveryConfig {
	return AutoRecoveryConfig{MaxRetries: 3, CooldownPeriod: 30 * time.Second, BackoffFactor: 2.0}
}

// AutoRecovery manages automatic session restart for transient errors,
// gated by a journal.DecisionLog so every restart (or refusal to restart)
// is recorded in the tamper-evident decision journal.
type AutoRecovery struct {
	config     AutoRecoveryConfig
	resumer    SessionResumer
	decisions  *journal.DecisionLog
	hitl       *HITLTracker
	mu         sync.Mutex
	retryState map[string]*retryInfo
}

type retryInfo struct {
	count     int
	lastRetry time.Time
}

// NewAutoRecovery creates an auto-recovery handler.
func NewAutoRecovery(resumer SessionResumer, decisions *journal.DecisionLog, hitl *HITLTracker, config AutoRecoveryConfig) *AutoRecovery {
	return &AutoRecovery{
		config:     config,
		resumer:    resumer,
		decisions:  decisions,
		hitl:       hitl,
		retryState: make(map[string]*retryInfo),
	}
}

// HandleSessionError evaluates a failed session and potentially
// auto-restarts it. Returns the new session if auto-recovery executed, nil
// otherwise.
func (ar *AutoRecovery) HandleSessionError(ctx context.Context, s *store.Session) *store.Session {
	s.Lock()
	sessionID := s.ID
	errMsg := s.Error
	exitReason := s.ExitReason
	provider := s.Provider
	repoPath := s.RepoPath
	repoName := s.RepoName
	prompt := s.Prompt
	model := s.Model
	budget := s.BudgetUSD
	spent := s.SpentUSD
	maxTurns := s.MaxTurns
	teamName := s.TeamName
	s.Unlock()

	errText := errMsg
	if errText == "" {
		errText = exitReason
	}
	if !isTransientError(errText) {
		return nil
	}

	ar.mu.Lock()
	state, ok := ar.retryState[sessionID]
	if !ok {
		state = &retryInfo{}
		ar.retryState[sessionID] = state
	}
	if state.count >= ar.config.MaxRetries {
		ar.mu.Unlock()
		return nil
	}
	cooldown := ar.config.CooldownPeriod
	for i := 0; i < state.count; i++ {
		cooldown = time.Duration(float64(cooldown) * ar.config.BackoffFactor)
	}
	if time.Since(state.lastRetry) < cooldown {
		ar.mu.Unlock()
		return nil
	}
	ar.mu.Unlock()

	decision := journal.AutonomousDecision{
		ID:            sessionID + "-retry-" + time.Now().UTC().Format("20060102T150405.000000000Z"),
		Category:      journal.DecisionRestart,
		RequiredLevel: journal.LevelAutoRecover,
		Rationale:     "Transient error detected: " + errText,
		Action:        "auto-restart session with same parameters",
		SessionID:     sessionID,
		RepoName:      repoName,
		Inputs: map[string]any{
			"error":       errText,
			"retry_count": state.count,
			"provider":    string(provider),
		},
	}

	if !ar.decisions.Propose(decision) {
		if ar.hitl != nil {
			ar.hitl.RecordAuto(MetricAutoRecovery, sessionID, repoName, "would have auto-restarted but autonomy level insufficient")
		}
		return nil
	}

	remaining := budget - spent
	if remaining < 0 {
		remaining = 0
	}
	opts := LaunchOptions{
		Provider:     provider,
		RepoPath:     repoPath,
		Prompt:       prompt,
		Model:        model,
		MaxBudgetUSD: remaining,
		MaxTurns:     maxTurns,
		TeamName:     teamName,
	}

	newSess, err := ar.resumer.Launch(ctx, opts)
	if err != nil {
		ar.decisions.RecordOutcome(decision.ID, journal.DecisionOutcome{
			EvaluatedAt: time.Now(),
			Success:     false,
			Details:     "relaunch failed: " + err.Error(),
		})
		return nil
	}

	ar.mu.Lock()
	state.count++
	state.lastRetry = time.Now()
	ar.mu.Unlock()

	if ar.hitl != nil {
		ar.hitl.RecordAuto(MetricAutoRecovery, newSess.ID, repoName, "auto-restarted from "+sessionID)
	}
	ar.decisions.RecordOutcome(decision.ID, journal.DecisionOutcome{
		EvaluatedAt: time.Now(),
		Success:     true,
		Details:     "relaunched as " + newSess.ID,
	})
	return newSess
}

// isTransientError checks if an error message matches known transient
// patterns, unless it also matches a non-transient (never retry) pattern.
func isTransientError(errMsg string) bool {
	lower := strings.ToLower(errMsg)
	for _, pattern := range NonTransientErrorPatterns {
		if strings.Contains(lower, strings.ToLower(pattern)) {
			return false
		}
	}
	for _, pattern := range TransientErrorPatterns {
		if strings.Contains(lower, strings.ToLower(pattern)) {
			return true
		}
	}
	return false
}

// ClearRetryState removes retry tracking for a session (e.g. after success).
func (ar *AutoRecovery) ClearRetryState(sessionID string) {
	ar.mu.Lock()
	delete(ar.retryState, sessionID)
	ar.mu.Unlock()
}
