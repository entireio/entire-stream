package stream

import (
	"fmt"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/devin"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

// parseRef reads an <agent>:<id> session reference: claude:<id>, pi:<id>,
// droid:<id>, cursor:<id>, codex:<id>, opencode:<id> or devin:<id>.
func parseRef(ref string) (agent, id string, err error) {
	return parseRefFor(ref, "entire stream")
}

// parseRefFor parses ref and uses cmdPrefix in the subagent hint (e.g.
// "entire stream" for resume, "entire stream attach" for attach).
func parseRefFor(ref, cmdPrefix string) (agent, id string, err error) {
	agent, id, ok := strings.Cut(ref, ":")
	_, known := resumeArgs[agent]
	rest := ref // a bare <root>:agent:<id>
	if known {
		rest = id
	}
	// A subagent's reference: its root is <agent>:<root> or a bare <root>
	// (one with a colon is an unknown agent's, refused below).
	if root, _, sub := strings.Cut(rest, ":agent:"); sub && (known || !strings.Contains(root, ":")) {
		if root == "" {
			use := "<agent>"
			if known {
				use = agent
			}
			return "", "", fmt.Errorf("missing the session ID: use %s:<session-id>", use)
		}
		use := cmdPrefix + " " + agent + ":" + root
		if !known { // by the ID's shape: OpenCode's; a UUID, Claude's or Codex's; else Claude's
			switch {
			case opencode.IsSessionID(root):
				use = cmdPrefix + " " + opencode.Name + ":" + root
			case codex.IsSessionID(root):
				use = cmdPrefix + " " + claude.Name + ":" + root + " or " + cmdPrefix + " " + codex.Name + ":" + root
			default:
				use = cmdPrefix + " " + claude.Name + ":" + root
			}
		}
		return "", "", fmt.Errorf("%q is a subagent, which streams with its root session: %s", ref, use)
	}
	switch {
	case !ok:
		return "", "", fmt.Errorf("%q names no agent: use claude:%s, pi:%s, droid:%s, cursor:%s, codex:%s, opencode:%s or devin:%s", ref, ref, ref, ref, ref, ref, ref, ref)
	case id == "":
		return "", "", fmt.Errorf("missing the session ID: use %s:<session-id>", agent)
	}
	if !known {
		return "", "", fmt.Errorf("unknown agent %q in %q: use claude:<session-id>, pi:<session-id>, droid:<session-id>, cursor:<session-id>, codex:<session-id>, opencode:<session-id> or devin:<session-id>", agent, ref)
	}
	return agent, id, nil
}

// resumeArgs are each agent's arguments that resume a session, its own
// spelling from its package.
var resumeArgs = map[string]func(id string) []string{
	claude.Name:   claude.ResumeArgs,
	pi.Name:       pi.ResumeArgs,
	droid.Name:    droid.ResumeArgs,
	cursor.Name:   cursor.ResumeArgs,
	codex.Name:    codex.ResumeArgs,
	opencode.Name: opencode.ResumeArgs,
	devin.Name:    devin.ResumeArgs,
}

// expandRef rewrites entire stream <agent>:<id> [flags] [-- agent-args…]
// as the agent's command that resumes that session, <agent> [flags] --
// <its resume arguments> [agent-args…]: a shortcut for a session that
// 'entire stream list' shows, nothing more. agent-args must not choose
// another session (the agent's last choice would win). Other arguments (a
// command, a flag) are returned as they are.
func expandRef(args []string) ([]string, error) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") || !strings.Contains(args[0], ":") {
		return args, nil
	}
	agent, id, err := parseRef(args[0])
	if err != nil {
		return nil, err
	}
	flags, extra := args[1:], []string(nil)
	if i := slices.Index(flags, "--"); i >= 0 {
		flags, extra = flags[:i], flags[i+1:]
	}
	out := append([]string{agent}, flags...)
	out = append(out, "--")
	out = append(out, resumeArgs[agent](id)...)
	return append(out, extra...), nil
}
