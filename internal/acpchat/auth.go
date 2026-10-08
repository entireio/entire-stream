package acpchat

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/entireio/entire-stream/internal/acpclient"
)

// codeAuthRequired is ACP's auth_required error: the agent needs the client
// to authenticate before it opens sessions.
const codeAuthRequired = -32000

// authMethod is one of the ways an agent offers to log in (initialize's
// authMethods).
type authMethod struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Type        string `json:"type"` // "env_var": log in with the environment variables in Vars
	Vars        []struct {
		Name string `json:"name"`
	} `json:"vars"`
	Meta struct {
		// A command the user runs in a terminal to log in (Copilot).
		TerminalAuth *struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		} `json:"terminal-auth"`
	} `json:"_meta"`
}

// authRequired reports whether err is the agent saying it needs a login.
func authRequired(err error) bool {
	var re *acpclient.RPCError
	return errors.As(err, &re) && re.Code == codeAuthRequired
}

// chooseAuth lists the agent's auth methods and, at a terminal, asks which
// one to log in with. ok is false when there is nothing to choose from or
// no one to ask (piped input: use --auth), or the user declines.
func (c *Chat) chooseAuth(ctx context.Context) (id string, ok bool, err error) {
	c.mu.Lock()
	methods := append([]authMethod(nil), c.authMethods...)
	c.mu.Unlock()
	if len(methods) == 0 {
		c.r.line("acp-chat: the agent needs a login but offers no auth methods; log in with the agent's own tool first")
		return "", false, nil
	}
	c.r.line("acp-chat: the agent needs a login. Its auth methods:")
	for i, m := range methods {
		c.r.line(termSafe(fmt.Sprintf("  %d. %s (%s): %s", i+1, m.Name, m.ID, m.Description)))
		if hint := authHint(m); hint != "" {
			c.r.line("     " + termSafe(hint))
		}
	}
	if !c.opts.Interactive {
		c.r.line("acp-chat: pass --auth ID to log in with one")
		return "", false, nil
	}
	for {
		c.r.prompt(fmt.Sprintf("log in with [1-%d, or Enter to quit]: ", len(methods)))
		var l inputLine
		select {
		case l, ok = <-c.lines:
			c.r.inputDone()
			if !ok {
				return "", false, nil
			}
		case <-ctx.Done():
			return "", false, ctx.Err()
		}
		answer := strings.TrimSpace(l.text)
		if answer == "" {
			return "", false, nil
		}
		for i, m := range methods {
			if answer == m.ID || answer == strconv.Itoa(i+1) {
				return m.ID, true, nil
			}
		}
		c.r.line(termSafe(fmt.Sprintf("  pick a number from 1 to %d or a method id (got %q)", len(methods), answer)))
	}
}

// authHint says what a method needs from the user before it can work.
func authHint(m authMethod) string {
	if t := m.Meta.TerminalAuth; t != nil && t.Command != "" {
		return "first run in a terminal: " + strings.TrimSpace(t.Command+" "+strings.Join(t.Args, " "))
	}
	if m.Type == "env_var" {
		var missing []string
		for _, v := range m.Vars {
			if os.Getenv(v.Name) == "" {
				missing = append(missing, v.Name)
			}
		}
		if len(missing) > 0 {
			return "needs " + strings.Join(missing, ", ") + " set in acp-chat's environment (not set)"
		}
	}
	return ""
}

// authenticate logs in with one of the agent's auth methods. A login can
// take a while (some open a browser or print a code on the agent's
// stderr), so it waits as long as the agent does. Only the method is
// mirrored (with the session's agent info once the session is open): the
// agent's answer may carry credentials in its _meta, and the debug server
// keeps message bodies verbatim.
func (c *Chat) authenticate(ctx context.Context, conn *acpclient.Conn, methodID string) error {
	c.mu.Lock()
	name, known := methodID, false
	for _, m := range c.authMethods {
		if m.ID == methodID {
			name, known = m.Name, true
		}
	}
	c.mu.Unlock()
	if !known {
		c.r.line(termSafe(fmt.Sprintf("acp-chat: %q is not one of the agent's auth methods; trying it anyway", methodID)))
	}
	c.r.line(termSafe(fmt.Sprintf("acp-chat: logging in with %s; follow the agent's instructions (it may open a browser or print a code)…", name)))
	params := map[string]any{"methodId": methodID}
	if err := conn.Call(ctx, "authenticate", params, nil); err != nil {
		c.mirror.agentError("authenticate", err, c.stderr())
		return fmt.Errorf("agent authenticate (%s): %w", methodID, err)
	}
	c.mu.Lock()
	c.authed = map[string]any{"params": params}
	c.mu.Unlock()
	c.r.line("acp-chat: logged in")
	return nil
}
