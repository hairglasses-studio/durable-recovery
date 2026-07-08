// Package journal implements a minimal autonomy decision gate plus an
// append-only, tamper-evident decision journal with deterministic replay.
//
// This is a deliberately small reconstruction of a much larger "autonomous
// decision engine" concept: given an AutonomyLevel and a proposed
// AutonomousDecision, Propose() gates execution on whether the level is
// sufficient, appends the verdict to an immutable journal, and lets an
// operator later replay the whole journal under a different simulated level
// or confidence threshold to answer "what would have happened if we'd been
// more/less autonomous at the time?" without re-executing anything.
package journal

import (
	"sync"
	"time"
)

// AutonomyLevel is an ordered ramp of how much a system is allowed to do
// without a human in the loop. Higher values imply everything lower levels
// allow, plus more.
type AutonomyLevel int

const (
	LevelObserve      AutonomyLevel = iota // never acts; only records what it would do
	LevelAutoRecover                       // may restart/resume crashed or transiently-failed work
	LevelAutoOptimize                      // may also make non-destructive tuning changes
	LevelFull                              // may take any registered decision category
)

// String renders a human-readable level name.
func (l AutonomyLevel) String() string {
	switch l {
	case LevelObserve:
		return "observe"
	case LevelAutoRecover:
		return "auto_recover"
	case LevelAutoOptimize:
		return "auto_optimize"
	case LevelFull:
		return "full"
	default:
		return "unknown"
	}
}

// DecisionCategory names the class of action a decision represents. Callers
// can define their own category strings; a few common ones are provided.
type DecisionCategory string

const (
	DecisionRestart  DecisionCategory = "restart"
	DecisionResume   DecisionCategory = "resume"
	DecisionCleanup  DecisionCategory = "cleanup"
	DecisionOptimize DecisionCategory = "optimize"
)

// DecisionOutcome records what actually happened after a decision executed.
type DecisionOutcome struct {
	EvaluatedAt time.Time `json:"evaluated_at"`
	Success     bool      `json:"success"`
	Details     string    `json:"details,omitempty"`
}

// DecisionEscalation records that a decision's confidence fell below the
// threshold required to auto-execute at the current level, so it was
// (or would be) routed to a human instead.
type DecisionEscalation struct {
	Reason     string  `json:"reason"`
	Confidence float64 `json:"confidence"`
	Threshold  float64 `json:"threshold"`
}

// AutonomousDecision is a single proposed-or-executed autonomous action.
type AutonomousDecision struct {
	ID            string           `json:"id"`
	Timestamp     time.Time        `json:"ts"`
	Category      DecisionCategory `json:"category"`
	RequiredLevel AutonomyLevel    `json:"required_level"`
	ActualLevel   AutonomyLevel    `json:"actual_level"`
	Executed      bool             `json:"executed"` // true if the action was actually taken
	Rationale     string           `json:"rationale"`
	Action        string           `json:"action"`
	Confidence    float64          `json:"confidence,omitempty"`
	SessionID     string           `json:"session_id,omitempty"`
	RepoName      string           `json:"repo_name,omitempty"`
	Inputs        map[string]any   `json:"inputs,omitempty"`

	Escalation *DecisionEscalation `json:"escalation,omitempty"`
	Outcome    *DecisionOutcome    `json:"outcome,omitempty"`
}

// DefaultEscalationThreshold is the default confidence floor below which an
// otherwise-approved decision is escalated to a human instead of executing.
const DefaultEscalationThreshold = 0.7

// DecisionLog is the live gate: given the current AutonomyLevel, Propose
// decides whether a caller may execute a decision, and if approved, hands
// the caller a decision ID to later report an Outcome against. Every
// Propose call is appended to the attached Journal (if any) regardless of
// the verdict, so denied and escalated decisions are auditable too.
type DecisionLog struct {
	mu        sync.Mutex
	level     AutonomyLevel
	threshold float64
	journal   *DecisionJournal
	seq       int
}

// NewDecisionLog creates a gate at the given autonomy level using
// DefaultEscalationThreshold. Attach a journal with SetJournal to persist
// every proposal.
func NewDecisionLog(level AutonomyLevel) *DecisionLog {
	return &DecisionLog{level: level, threshold: DefaultEscalationThreshold}
}

// SetJournal attaches a DecisionJournal that every Propose call is appended
// to.
func (dl *DecisionLog) SetJournal(j *DecisionJournal) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	dl.journal = j
}

// SetThreshold overrides the escalation confidence floor.
func (dl *DecisionLog) SetThreshold(threshold float64) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	dl.threshold = clampConfidence(threshold)
}

// Level returns the current autonomy level.
func (dl *DecisionLog) Level() AutonomyLevel {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl.level
}

// SetLevel updates the autonomy level (e.g. as part of a ramp schedule).
func (dl *DecisionLog) SetLevel(level AutonomyLevel) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	dl.level = level
}

// Propose evaluates d against the current autonomy level and confidence
// threshold, appends the verdict to the journal, and returns true if the
// caller is cleared to execute the action. Propose mutates d.Timestamp,
// d.ActualLevel, d.Executed, and d.Escalation before recording it.
func (dl *DecisionLog) Propose(d AutonomousDecision) bool {
	dl.mu.Lock()
	level := dl.level
	threshold := dl.threshold
	j := dl.journal
	dl.seq++
	dl.mu.Unlock()

	if d.Timestamp.IsZero() {
		d.Timestamp = time.Now().UTC()
	}
	d.ActualLevel = level

	allowed := level >= d.RequiredLevel
	if allowed && d.Confidence > 0 && d.Confidence < threshold {
		allowed = false
		d.Escalation = &DecisionEscalation{
			Reason:     "confidence below escalation threshold",
			Confidence: d.Confidence,
			Threshold:  threshold,
		}
	}
	d.Executed = allowed

	if j != nil {
		j.Append(d)
	}
	return allowed
}

// RecordOutcome attaches an outcome to the most recent journal entry with
// the given decision ID, if a journal is attached.
func (dl *DecisionLog) RecordOutcome(decisionID string, outcome DecisionOutcome) {
	dl.mu.Lock()
	j := dl.journal
	dl.mu.Unlock()
	if j == nil {
		return
	}
	j.AttachOutcome(decisionID, outcome)
}

func clampConfidence(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
