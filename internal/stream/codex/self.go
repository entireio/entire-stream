package codex

import (
	"context"
	"os"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// The variables Codex sets for the commands it runs (in its app-server
// daemon and with --no-daemon alike): its session's thread ID, which is
// the session's ID in the live stream. The daemon doesn't pass entire
// stream's ENTIRE_STREAM_SELF on, so these say which live session is the
// caller's own.
const (
	threadIDEnv  = "CODEX_THREAD_ID"
	sessionIDEnv = "CODEX_SESSION_ID"
)

// Self is the Codex session a command runs in, from Codex's variables
// (Thread), a sub-agent's taken to its top session (Root), looked up in
// Codex's home from the environment (Home); none outside Codex. An agent
// Codex starts (claude -p as a worker) inherits the variables too: only
// Codex's own commands should take them as theirs.
func Self(ctx context.Context) agentrun.AgentSelf {
	id := Thread()
	if id == "" {
		return agentrun.AgentSelf{}
	}
	return agentrun.AgentSelf{Agent: agent.AgentName, SessionID: Root(ctx, Home(""), id, "")}
}

// Thread is the Codex thread a command runs in: CODEX_THREAD_ID, else
// CODEX_SESSION_ID; "" outside Codex.
func Thread() string {
	if id := os.Getenv(threadIDEnv); id != "" {
		return id
	}
	return os.Getenv(sessionIDEnv)
}

// AgentSelf is the live session of Codex session id (already its top
// session).
func AgentSelf(id string) agentrun.AgentSelf {
	if id == "" {
		return agentrun.AgentSelf{}
	}
	return agentrun.AgentSelf{Agent: agent.AgentName, SessionID: id}
}

// Home is Codex's home: the one a hook's transcript_path is in (no
// variable needed: entire's plugin dispatcher may not pass CODEX_HOME on),
// else $CODEX_HOME, else ~/.codex; "" when none can be told.
func Home(transcriptPath string) string {
	if home, ok := agent.HomeOfRollout(transcriptPath); ok {
		return home
	}
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return ""
	}
	return home
}

// Root is Codex session id's top session: a sub-agent's hooks and commands
// carry its own thread ID, but only the session that spawned it streams
// (agent.RootThread, read from the rollouts in home, newest first, bounded
// by ctx; rollout, a hook's transcript_path, is read at once when it is
// id's). id as it is when that can't be told.
func Root(ctx context.Context, home, id, rollout string) string {
	if home == "" || id == "" {
		return id
	}
	return agent.RootThread(ctx, home, id, rollout)
}
