package agentrun

import (
	"context"
	"encoding/hex"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/livestream"
)

// SelfEnv is set in the environment of the agent Launch runs, to
// "<run ID>:<checkout>": this process's livestream.RunID, which the lock of
// each session it streams names, and the checkout whose stream state holds
// those locks. list --live, run by the agent (its shell commands inherit
// it), marks those sessions "self": the agent's own, which it leaves out.
const SelfEnv = "ENTIRE_STREAM_SELF"

// runIDLen is the length of a livestream.RunID.
const runIDLen = 32

// selfValue is SelfEnv's value for this process streaming checkout repo
// (when repo is "", list --live looks in its own checkout).
func selfValue(repo string) string {
	return livestream.RunID() + ":" + repo
}

// checkout is the checkout streamed, once baseline knew it.
func (s *Status) checkout() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.repo
}

// selfSessions is which of the sessions listed are the caller's own: those
// whose lock, in the stream state of the checkout SelfEnv names, names the
// run SelfEnv names (the agent may have moved to another worktree of the
// repository). SelfEnv is only trusted that far: a run ID that isn't one,
// or a checkout that is not one of project's repository's worktrees (as git
// lists them from project), marks nothing and reads nothing; without a
// checkout, project's own state is read. Any failure marks nothing.
func selfSessions(ctx context.Context, project *Checkout, sessions []livestream.LiveSession, env string) map[string]bool {
	run, repo, ok := parseSelf(env)
	if !ok || len(sessions) == 0 {
		return nil
	}
	switch {
	case repo == "" || sameDir(repo, project.Repo):
		repo = project.Repo
	case !isWorktree(ctx, project.Repo, repo):
		return nil
	}
	dir, err := OpenStreams(repo)
	if err != nil {
		return nil
	}
	defer dir.Close()
	self := map[string]bool{}
	for _, s := range sessions {
		if s.SessionID == "" {
			continue
		}
		if h, ok := livestream.ReadHolder(dir, s.SessionID); ok && h.Run == run {
			self[s.SessionID] = true
		}
	}
	return self
}

// AgentSelf is the caller's own session as the agent running it tells it,
// from the variables it sets for the commands it runs: the live session
// whose agent is Agent (session.open's agent name) and whose ID is
// SessionID. It counts beside what SelfEnv marks (an agent that runs
// commands where SelfEnv doesn't reach, or an agent it started), and like
// SelfEnv only for a session the caller's account owns (marks.isSelf).
type AgentSelf struct{ Agent, SessionID string }

// ownSessions is selfSessions and the session self names, exactly (an
// agent another started can have that one's session as its own too).
func ownSessions(ctx context.Context, project *Checkout, sessions []livestream.LiveSession, env string, self AgentSelf) map[string]bool {
	own := selfSessions(ctx, project, sessions, env)
	if self.Agent == "" || self.SessionID == "" {
		return own
	}
	for _, s := range sessions {
		if s.Agent == self.Agent && s.SessionID == self.SessionID {
			if own == nil {
				own = map[string]bool{}
			}
			own[s.SessionID] = true
		}
	}
	return own
}

// isWorktree reports whether dir is one of the worktrees of repo's
// repository, as git lists them in repo.
func isWorktree(ctx context.Context, repo, dir string) bool {
	out, err := gitCmd(ctx, repo, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return false
	}
	for _, f := range strings.Split(string(out), "\x00") {
		if p, ok := strings.CutPrefix(f, "worktree "); ok && sameDir(filepath.FromSlash(p), dir) {
			return true
		}
	}
	return false
}

// parseSelf reads SelfEnv's value: a run ID, then ":" and an absolute
// checkout path or nothing.
func parseSelf(v string) (run, repo string, ok bool) {
	run, repo, _ = strings.Cut(v, ":")
	if _, err := hex.DecodeString(run); err != nil || len(run) != runIDLen || strings.ToLower(run) != run {
		return "", "", false
	}
	switch {
	case repo == "":
		return run, "", true
	case !filepath.IsAbs(repo):
		return "", "", false
	}
	return run, filepath.Clean(repo), true
}

// sameDir reports whether a and b are the same folder, as given or
// resolved.
func sameDir(a, b string) bool {
	return a == b || Resolved(a) == Resolved(b)
}
