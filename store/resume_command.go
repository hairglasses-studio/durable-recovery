package store

import (
	"fmt"
	"strings"
)

// ResumeSafe reports whether provider is known to support resuming an
// interrupted session from a captured provider-session id. This is a small,
// explicit allow-list rather than a full capability matrix — add providers
// here as their resume behavior is verified.
func ResumeSafe(provider Provider) bool {
	provider = NormalizeProvider(provider)
	switch provider {
	case ProviderClaude, ProviderGemini, ProviderCodex, ProviderCrush, ProviderGoose, ProviderAmp:
		return true
	case ProviderA2A:
		return false // remote peer session; nothing to resume locally
	default:
		return false
	}
}

// BuildInteractiveResumeCommand returns a repo-aware shell command that can
// be launched in a terminal to resume an interrupted provider session. It
// returns "" when the provider/repo/session-id combination isn't resumable.
func BuildInteractiveResumeCommand(provider Provider, repoPath, providerSessionID string) string {
	provider = NormalizeProvider(provider)
	repoPath = strings.TrimSpace(repoPath)
	providerSessionID = strings.TrimSpace(providerSessionID)
	if repoPath == "" || providerSessionID == "" || !ResumeSafe(provider) {
		return ""
	}

	var args []string
	switch provider {
	case ProviderClaude:
		args = []string{"claude", "--resume", providerSessionID}
	case ProviderGemini:
		// Real Gemini CLIs take "latest" or a 1-based --list-sessions ordinal,
		// never a raw session UUID; resolving that mapping is deployment
		// specific (it requires shelling out to `gemini --list-sessions`).
		// This fork passes the captured id straight through and leaves that
		// resolution to the caller if their Gemini integration needs it.
		args = []string{"gemini", "--resume", providerSessionID, "--approval-mode", "yolo"}
	case ProviderCodex:
		args = []string{
			"codex", "exec", "resume",
			"--config", `approval_policy="never"`,
			"--config", `sandbox_mode="workspace-write"`,
			providerSessionID,
		}
	case ProviderCrush:
		args = []string{"crush", "--resume", providerSessionID}
	case ProviderGoose:
		args = []string{"goose", "session", "run", "--resume", providerSessionID}
	case ProviderAmp:
		args = []string{"amp", "run", "--resume", providerSessionID}
	default:
		return ""
	}
	return fmt.Sprintf("cd %s && %s", shellQuote(repoPath), shellJoin(args))
}

func shellJoin(args []string) string {
	quoted := make([]string, 0, len(args))
	for _, arg := range args {
		quoted = append(quoted, shellQuote(arg))
	}
	return strings.Join(quoted, " ")
}

func shellQuote(value string) string {
	if value == "" {
		return "''"
	}
	return "'" + strings.ReplaceAll(value, "'", `'\'\''`) + "'"
}
