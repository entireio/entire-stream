package stream

import (
	"fmt"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

// parseRef reads an <agent>:<id> session reference: claude:<id>, pi:<id>,
// droid:<id>, cursor:<id> or codex:<id>. cmd, the command the reference is
// given to (entire stream attach, entire stream), names the one that
// streams a Claude subagent's root session.
func parseRef(ref, cmd string) (agent, id string, err error) {
	agent, id, ok := strings.Cut(ref, ":")
	if !strings.HasPrefix(ref, pi.Name+":") && !strings.HasPrefix(ref, droid.Name+":") && !strings.HasPrefix(ref, cursor.Name+":") && !strings.HasPrefix(ref, codex.Name+":") {
		if root, _, sub := strings.Cut(strings.TrimPrefix(ref, claude.Name+":"), ":agent:"); sub {
			return "", "", fmt.Errorf("%q is a subagent, which streams with its root session: %s claude:%s", ref, cmd, root)
		}
	}
	switch {
	case !ok:
		return "", "", fmt.Errorf("%q names no agent: use claude:%s, pi:%s, droid:%s, cursor:%s or codex:%s", ref, ref, ref, ref, ref, ref)
	case agent != claude.Name && agent != pi.Name && agent != droid.Name && agent != cursor.Name && agent != codex.Name:
		return "", "", fmt.Errorf("unknown agent %q in %q: use claude:<session-id>, pi:<session-id>, droid:<session-id>, cursor:<session-id> or codex:<session-id>", agent, ref)
	case id == "":
		return "", "", fmt.Errorf("missing the session ID: use %s:<session-id>", agent)
	}
	return agent, id, nil
}

// expandRef rewrites entire stream <agent>:<id> [flags] [-- agent-args…]
// as the agent's command that resumes that session, <agent> [flags] --
// <its resume arguments> [agent-args…]: a shortcut for a session that
// 'entire stream list' shows, nothing more. agent-args must not choose
// another session (the agent's last choice would win). Other arguments (a command, a
// flag) are returned as they are.
func expandRef(args []string) ([]string, error) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") || !strings.Contains(args[0], ":") {
		return args, nil
	}
	agent, id, err := parseRef(args[0], "entire stream")
	if err != nil {
		return nil, err
	}
	flags, extra := args[1:], []string(nil)
	if i := slices.Index(flags, "--"); i >= 0 {
		flags, extra = flags[:i], flags[i+1:]
	}
	resume, err := resumeArgs(agent, id)
	if err != nil {
		return nil, err
	}
	out := append([]string{agent}, flags...)
	out = append(out, "--")
	out = append(out, resume...)
	return append(out, extra...), nil
}

// resumeArgs are agent's arguments that resume session id; agent is one
// parseRef accepts.
func resumeArgs(agent, id string) ([]string, error) {
	switch agent {
	case claude.Name:
		return claude.ResumeArgs(id), nil
	case pi.Name:
		return pi.ResumeArgs(id), nil
	case droid.Name:
		return droid.ResumeArgs(id), nil
	case cursor.Name:
		return cursor.ResumeArgs(id), nil
	case codex.Name:
		return codex.ResumeArgs(id), nil
	}
	return nil, fmt.Errorf("no resume for agent %q", agent)
}
