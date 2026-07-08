package journal

import (
	"fmt"
	"time"
)

// ReplayConfig controls which journal entries are replayed and under what
// simulated policy settings. Replay never executes actions or mutates the
// journal — it only re-evaluates the stored decision against a hypothetical
// autonomy level / confidence threshold.
type ReplayConfig struct {
	// Limit caps the number of entries replayed. 0 means all.
	Limit int

	// DecisionID replays a single specific decision. Takes precedence over Limit.
	DecisionID string

	// SimulatedLevel simulates a different autonomy level. Nil uses the
	// level recorded on each entry (ActualLevel).
	SimulatedLevel *AutonomyLevel

	// SimulatedThreshold simulates a different confidence floor. Nil uses
	// DefaultEscalationThreshold.
	SimulatedThreshold *float64

	// Since/Until filter entries by RecordedAt. Zero means no filter.
	Since time.Time
	Until time.Time
}

// ReplayEntry is the outcome of re-evaluating one journal entry.
type ReplayEntry struct {
	DecisionID        string           `json:"decision_id"`
	Category          DecisionCategory `json:"category"`
	OriginalExecuted  bool             `json:"original_executed"`
	WouldExecute      bool             `json:"would_execute"`
	Changed           bool             `json:"changed"`
	ExecutionChanged  bool             `json:"execution_changed"`
	SimulatedEscalate bool             `json:"simulated_escalate"`
}

// ReplayResult is the read-only result of one replay run.
type ReplayResult struct {
	DryRun              bool          `json:"dry_run"` // always true
	DecisionID          string        `json:"decision_id,omitempty"`
	Count               int           `json:"count"`
	ChangedCount        int           `json:"changed_count"`
	ExecutionDeltaCount int           `json:"execution_delta_count"`
	SimulatedLevel      AutonomyLevel `json:"simulated_level"`
	SimulatedLevelName  string        `json:"simulated_level_name"`
	LevelOverridden     bool          `json:"level_overridden"`
	SimulatedThreshold  float64       `json:"simulated_threshold"`
	ThresholdOverridden bool          `json:"threshold_overridden"`
	Entries             []ReplayEntry `json:"entries"`
}

// ReplayCategoryStats is a per-category breakdown within a replay.
type ReplayCategoryStats struct {
	Total          int `json:"total"`
	Changed        int `json:"changed"`
	ExecutionDelta int `json:"execution_delta"`
	WouldGain      int `json:"would_gain"`
	WouldLose      int `json:"would_lose"`
}

// Replay re-evaluates a snapshot of the journal under cfg. Entirely
// read-only.
func (j *DecisionJournal) Replay(cfg ReplayConfig) ReplayResult {
	entries := j.selectForReplay(cfg)

	simLevel := LevelObserve
	levelOverridden := false
	if cfg.SimulatedLevel != nil {
		simLevel = *cfg.SimulatedLevel
		levelOverridden = true
	} else if len(entries) > 0 {
		simLevel = entries[0].Decision.ActualLevel
	}

	simThreshold := DefaultEscalationThreshold
	thresholdOverridden := false
	if cfg.SimulatedThreshold != nil {
		simThreshold = clampConfidence(*cfg.SimulatedThreshold)
		thresholdOverridden = true
	}

	result := ReplayResult{
		DryRun:              true,
		DecisionID:          cfg.DecisionID,
		SimulatedLevel:      simLevel,
		SimulatedLevelName:  simLevel.String(),
		LevelOverridden:     levelOverridden,
		SimulatedThreshold:  simThreshold,
		ThresholdOverridden: thresholdOverridden,
		Entries:             make([]ReplayEntry, 0, len(entries)),
	}

	for _, e := range entries {
		level := simLevel
		if !levelOverridden {
			level = e.Decision.ActualLevel
		}
		entry := replayOne(e.Decision, level, simThreshold)
		result.Entries = append(result.Entries, entry)
		if entry.Changed {
			result.ChangedCount++
		}
		if entry.ExecutionChanged {
			result.ExecutionDeltaCount++
		}
	}
	result.Count = len(result.Entries)
	return result
}

// ReplayDiff returns only the entries whose verdict would change under cfg.
func (j *DecisionJournal) ReplayDiff(cfg ReplayConfig) ReplayResult {
	full := j.Replay(cfg)
	out := full
	out.Entries = make([]ReplayEntry, 0)
	for _, e := range full.Entries {
		if e.Changed {
			out.Entries = append(out.Entries, e)
		}
	}
	out.Count = len(out.Entries)
	return out
}

// ReplaySummary returns a per-category breakdown of replay changes.
func (j *DecisionJournal) ReplaySummary(cfg ReplayConfig) map[DecisionCategory]ReplayCategoryStats {
	full := j.Replay(cfg)
	stats := make(map[DecisionCategory]ReplayCategoryStats)
	for _, e := range full.Entries {
		s := stats[e.Category]
		s.Total++
		if e.Changed {
			s.Changed++
		}
		if e.ExecutionChanged {
			s.ExecutionDelta++
		}
		if e.WouldExecute && !e.OriginalExecuted {
			s.WouldGain++
		}
		if !e.WouldExecute && e.OriginalExecuted {
			s.WouldLose++
		}
		stats[e.Category] = s
	}
	return stats
}

func (j *DecisionJournal) selectForReplay(cfg ReplayConfig) []DecisionJournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()

	if cfg.DecisionID != "" {
		for i := len(j.entries) - 1; i >= 0; i-- {
			if j.entries[i].Decision.ID == cfg.DecisionID {
				return []DecisionJournalEntry{j.entries[i]}
			}
		}
		return nil
	}

	var filtered []DecisionJournalEntry
	for _, e := range j.entries {
		if !cfg.Since.IsZero() && e.RecordedAt.Before(cfg.Since) {
			continue
		}
		if !cfg.Until.IsZero() && e.RecordedAt.After(cfg.Until) {
			continue
		}
		filtered = append(filtered, e)
	}

	if cfg.Limit <= 0 || len(filtered) <= cfg.Limit {
		out := make([]DecisionJournalEntry, len(filtered))
		copy(out, filtered)
		return out
	}
	start := len(filtered) - cfg.Limit
	out := make([]DecisionJournalEntry, cfg.Limit)
	copy(out, filtered[start:])
	return out
}

func replayOne(d AutonomousDecision, level AutonomyLevel, threshold float64) ReplayEntry {
	wouldExecute := level >= d.RequiredLevel
	escalate := false
	if wouldExecute && d.Confidence > 0 && d.Confidence < threshold {
		wouldExecute = false
		escalate = true
	}
	return ReplayEntry{
		DecisionID:        d.ID,
		Category:          d.Category,
		OriginalExecuted:  d.Executed,
		WouldExecute:      wouldExecute,
		Changed:           wouldExecute != d.Executed,
		ExecutionChanged:  wouldExecute != d.Executed,
		SimulatedEscalate: escalate,
	}
}

// FormatReplayResult renders a ReplayResult as a single human-readable line.
func FormatReplayResult(r ReplayResult) string {
	return fmt.Sprintf("replay: %d entries, %d changed, %d execution-delta, level=%s threshold=%.2f",
		r.Count, r.ChangedCount, r.ExecutionDeltaCount, r.SimulatedLevelName, r.SimulatedThreshold)
}
