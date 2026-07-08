// Package checkpoint provides durable, side-effect-bounded checkpointing
// primitives used by the crash-recovery and power-loss-resume planners:
// git-commit checkpoints, a lightweight phase/cycle scratchpad, a per-session
// cost ledger, a stale-lock-file detector, and an append-only resume ledger.
//
// Everything here is deterministic and either read-only or writes to a
// caller-supplied path — nothing dials out, and nothing snapshots or commits
// data outside the exclude list below.
package checkpoint

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

// gitCmdTimeout bounds every git subprocess spawned by CreateCheckpoint.
const gitCmdTimeout = 30 * time.Second

// Excludes lists pathspec patterns excluded from checkpoint staging so
// secrets, credentials, databases, and bulky dependency dirs are never
// swept into a checkpoint commit. Callers may extend this slice (append,
// don't mutate in place) before calling CreateCheckpoint.
var Excludes = []string{
	".env",
	".env.*",
	"*.pem",
	"*.key",
	"*.p12",
	"credentials.json",
	"credentials.yaml",
	"credentials.yml",
	"credentials.xml",
	"credentials.toml",
	"*-secret.json",
	"*-secret.yaml",
	"*-secret.yml",
	"*.secret",
	".env.secret",
	"*.sqlite",
	"*.db",
	"node_modules/",
	"vendor/",
}

// CreateCheckpoint creates a git checkpoint (commit + tag) for repoPath.
// It only commits if the working tree is dirty, and it stages everything
// except the Excludes patterns so secrets never land in a checkpoint.
func CreateCheckpoint(repoPath string, count int, spendUSD float64, turnCount int) error {
	ctx, cancel := context.WithTimeout(context.Background(), gitCmdTimeout)
	defer cancel()

	gitEnv := append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_EDITOR=true")
	if os.Getenv("GIT_AUTHOR_NAME") == "" {
		gitEnv = append(gitEnv, "GIT_AUTHOR_NAME=durable-recovery")
	}
	if os.Getenv("GIT_AUTHOR_EMAIL") == "" {
		gitEnv = append(gitEnv, "GIT_AUTHOR_EMAIL=durable-recovery@local.invalid")
	}
	if os.Getenv("GIT_COMMITTER_NAME") == "" {
		gitEnv = append(gitEnv, "GIT_COMMITTER_NAME=durable-recovery")
	}
	if os.Getenv("GIT_COMMITTER_EMAIL") == "" {
		gitEnv = append(gitEnv, "GIT_COMMITTER_EMAIL=durable-recovery@local.invalid")
	}

	statusCmd := exec.CommandContext(ctx, "git", "status", "--porcelain")
	statusCmd.Dir = repoPath
	statusCmd.Env = gitEnv
	out, err := statusCmd.Output()
	if err != nil {
		return fmt.Errorf("git status: %w", err)
	}
	if strings.TrimSpace(string(out)) == "" {
		return nil // nothing to commit
	}

	addArgs := []string{"add", "-A", "--"}
	for _, excl := range Excludes {
		addArgs = append(addArgs, ":(exclude)"+excl)
	}
	addCmd := exec.CommandContext(ctx, "git", addArgs...)
	addCmd.Dir = repoPath
	addCmd.Env = gitEnv
	if err := addCmd.Run(); err != nil {
		return fmt.Errorf("git add: %w", err)
	}

	msg := fmt.Sprintf("checkpoint #%d ($%.2f, %d turns)", count, spendUSD, turnCount)
	commitCmd := exec.CommandContext(ctx, "git", "commit", "-m", msg)
	commitCmd.Dir = repoPath
	commitCmd.Env = gitEnv
	if err := commitCmd.Run(); err != nil {
		return fmt.Errorf("git commit: %w", err)
	}

	ts := time.Now().Format("20060102-150405")
	tag := fmt.Sprintf("checkpoint-%d-%s", count, ts)
	tagCmd := exec.CommandContext(ctx, "git", "tag", tag)
	tagCmd.Dir = repoPath
	tagCmd.Env = gitEnv
	if err := tagCmd.Run(); err != nil {
		return fmt.Errorf("git tag: %w", err)
	}

	return nil
}
