// Package crashrecovery detects crashed CLI sessions from on-disk state,
// builds a prioritized recovery plan, and (optionally) executes it. The
// detector and planner are pure file reads; only ExecuteRecovery and
// AutoRecovery actually resume or relaunch anything, and both do so through
// the small SessionResumer interface below rather than a concrete session
// manager — callers plug in their own launcher.
package crashrecovery

import (
	"context"
	"sync"
	"time"

	"github.com/hairglasses-studio/durable-recovery/store"
)

// LaunchOptions is the minimal set of fields AutoRecovery needs to relaunch
// a session with the same shape it had before failing.
type LaunchOptions struct {
	Provider     store.Provider
	RepoPath     string
	Prompt       string
	Model        string
	MaxBudgetUSD float64
	MaxTurns     int
	TeamName     string
}

// SessionResumer is the minimal surface a real session manager must expose
// for crash recovery and auto-recovery to do their job. It replaces what
// would otherwise be a dependency on a large, concrete Manager type — any
// launcher (a real provider-spawning one, or the DemoResumer below) can
// implement it.
type SessionResumer interface {
	// Resume relaunches a specific interrupted provider session in repoPath.
	Resume(ctx context.Context, repoPath string, provider store.Provider, providerSessionID, prompt string) (*store.Session, error)
	// Launch starts a brand-new session (used by AutoRecovery to relaunch
	// with the same prompt/parameters after a transient failure).
	Launch(ctx context.Context, opts LaunchOptions) (*store.Session, error)
	// List returns known sessions, optionally filtered by repo path ("" = all).
	List(repoPath string) []*store.Session
}

// DemoResumer is an in-memory SessionResumer for examples and tests. It
// does not spawn any process — Resume/Launch simply record a new Session in
// the attached Store with Status=Running, so callers can see the shape of a
// recovery plan being carried out without wiring up a real CLI launcher.
type DemoResumer struct {
	mu    sync.Mutex
	Store store.Store
	seq   int
}

// NewDemoResumer creates a DemoResumer backed by st.
func NewDemoResumer(st store.Store) *DemoResumer {
	return &DemoResumer{Store: st}
}

// Resume implements SessionResumer.
func (d *DemoResumer) Resume(ctx context.Context, repoPath string, provider store.Provider, providerSessionID, prompt string) (*store.Session, error) {
	d.mu.Lock()
	d.seq++
	seq := d.seq
	d.mu.Unlock()
	s := &store.Session{
		ID:                idFromSeq("resumed", seq),
		Provider:          provider,
		ProviderSessionID: providerSessionID,
		RepoPath:          repoPath,
		Prompt:            prompt,
		Status:            store.StatusRunning,
		LaunchedAt:        time.Now().UTC(),
		LastActivity:      time.Now().UTC(),
	}
	if d.Store != nil {
		if err := d.Store.SaveSession(ctx, s); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Launch implements SessionResumer.
func (d *DemoResumer) Launch(ctx context.Context, opts LaunchOptions) (*store.Session, error) {
	d.mu.Lock()
	d.seq++
	seq := d.seq
	d.mu.Unlock()
	s := &store.Session{
		ID:           idFromSeq("launched", seq),
		Provider:     opts.Provider,
		RepoPath:     opts.RepoPath,
		Prompt:       opts.Prompt,
		Model:        opts.Model,
		BudgetUSD:    opts.MaxBudgetUSD,
		MaxTurns:     opts.MaxTurns,
		TeamName:     opts.TeamName,
		Status:       store.StatusRunning,
		LaunchedAt:   time.Now().UTC(),
		LastActivity: time.Now().UTC(),
	}
	if d.Store != nil {
		if err := d.Store.SaveSession(ctx, s); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// List implements SessionResumer.
func (d *DemoResumer) List(repoPath string) []*store.Session {
	if d.Store == nil {
		return nil
	}
	sessions, _ := d.Store.ListSessions(context.Background(), store.ListOpts{RepoPath: repoPath})
	return sessions
}

func idFromSeq(prefix string, seq int) string {
	return prefix + "-" + timeSeq(seq)
}

func timeSeq(seq int) string {
	return time.Now().UTC().Format("20060102T150405Z") + "-" + itoa(seq)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// HITLEvent is a human-in-the-loop notification recorded when autonomy
// takes (or would take) an action without a person driving it.
type HITLEvent struct {
	Metric     string
	SessionID  string
	RepoName   string
	Note       string
	RecordedAt time.Time
}

const MetricAutoRecovery = "auto_recovery"

// HITLTracker is an in-memory log of HITL notifications. A real deployment
// would fan these out to Slack/email/etc.; this fork just keeps them
// queryable so operators can review what autonomy did on their behalf.
type HITLTracker struct {
	mu     sync.Mutex
	events []HITLEvent
}

// NewHITLTracker returns an empty tracker.
func NewHITLTracker() *HITLTracker { return &HITLTracker{} }

// RecordAuto appends a HITL notification.
func (h *HITLTracker) RecordAuto(metric, sessionID, repoName, note string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, HITLEvent{
		Metric:     metric,
		SessionID:  sessionID,
		RepoName:   repoName,
		Note:       note,
		RecordedAt: time.Now().UTC(),
	})
}

// Events returns a copy of every recorded HITL event.
func (h *HITLTracker) Events() []HITLEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]HITLEvent, len(h.events))
	copy(out, h.events)
	return out
}
