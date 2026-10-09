package acpchat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/entireio/entire-stream/internal/acpclient"
)

// configOption is one of the agent's session settings (ACP config options:
// mode, model, effort, ...).
type configOption struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Type         string          `json:"type"` // "select" or "boolean"
	CurrentValue json.RawMessage `json:"currentValue"`
	Options      []configChoice  `json:"options"`
}

// configChoice is one value of a select option, or a group of them
// (SessionConfigSelectGroup: no value, its own options).
type configChoice struct {
	Value   json.RawMessage `json:"value"`
	Name    string          `json:"name"`
	Options []configChoice  `json:"options"`
}

func rawString(v json.RawMessage) string {
	var s string
	if json.Unmarshal(v, &s) == nil {
		return s
	}
	return strings.TrimSpace(string(v))
}

func (o configOption) current() string { return rawString(o.CurrentValue) }

// choices lists the values a setting takes, with groups flattened.
func (o configOption) choices() []string {
	if o.Type == "boolean" {
		return []string{"on", "off"}
	}
	var out []string
	var add func([]configChoice)
	add = func(cs []configChoice) {
		for _, c := range cs {
			if len(c.Value) == 0 { // a group
				add(c.Options)
				continue
			}
			out = append(out, rawString(c.Value))
		}
	}
	add(o.Options)
	return out
}

// parseBool reads a boolean setting's value as typed.
func parseBool(s string) (v, ok bool) {
	switch strings.ToLower(s) {
	case "on", "true", "yes", "1":
		return true, true
	case "off", "false", "no", "0":
		return false, true
	}
	return false, false
}

// setConfig replaces the known settings with those in a session result or
// config_option_update, if it carries any.
func (c *Chat) setConfig(raw json.RawMessage) {
	var r struct {
		ConfigOptions json.RawMessage `json:"configOptions"`
	}
	var opts []configOption
	if json.Unmarshal(raw, &r) != nil || len(r.ConfigOptions) == 0 || json.Unmarshal(r.ConfigOptions, &opts) != nil || opts == nil {
		return
	}
	c.mu.Lock()
	c.config = opts
	sid := c.sessionID
	c.mu.Unlock()
	c.mirror.noteConfig(sid, r.ConfigOptions)
}

func (c *Chat) configByID(id string) (configOption, bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.config {
		if o.ID == id {
			return o, true, true
		}
	}
	return configOption{}, false, len(c.config) > 0
}

func (c *Chat) currentSession() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID
}

// openSession starts (session/new), loads (session/load: the agent replays
// the history first) or resumes (session/resume) a session, mirrors the
// request and the agent's answer, and makes it the chat's session.
func (c *Chat) openSession(ctx context.Context, conn *acpclient.Conn, method, id, cwd string) error {
	params := map[string]any{"cwd": cwd, "mcpServers": []any{}}
	if id != "" {
		params["sessionId"] = id
	}
	switch method {
	case "session/load":
		c.r.line(fmt.Sprintf("acp-chat: loading session %s (cwd %s); the agent replays its history:", id, cwd))
		// Marked, so viewers and the debug server know these updates are
		// history, not new turns.
		c.mirror.event(id, "replay", map[string]any{"state": "start", "method": method})
		c.setReplaying(true)
	case "session/resume":
		c.r.line(fmt.Sprintf("acp-chat: resuming session %s (cwd %s)", id, cwd))
	}
	var res json.RawMessage
	err := conn.Call(ctx, method, params, &res)
	var loginErr error
	if authRequired(err) {
		// The agent needs a login first (ACP auth_required): log in and try
		// once more, inside the replay markers so they wrap the history once.
		var tried bool
		if tried, loginErr = c.login(ctx, conn); tried && loginErr == nil {
			res = nil
			err = conn.Call(ctx, method, params, &res)
		}
	}
	if method == "session/load" {
		c.setReplaying(false)
		c.mirror.event(id, "replay", map[string]any{"state": "end", "method": method})
		c.r.line("acp-chat: ── end of history ──")
	}
	if loginErr != nil {
		return loginErr // authenticate mirrored its own failure
	}
	if err != nil {
		c.mirror.agentError(method, err, c.stderr())
		return fmt.Errorf("agent %s: %w", method, err)
	}
	if id == "" {
		var s struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(res, &s)
		id = s.SessionID
	}
	c.mu.Lock()
	c.sessionID = id
	init, initParams, authed := c.agentInit, c.initParams, c.authed
	c.mu.Unlock()
	c.setConfig(res)
	// The agent's own answers (name, capabilities, modes, settings) never
	// appear in its update stream, so mirror them, with what was asked.
	ev := map[string]any{
		"initialize": init, "initializeParams": initParams,
		"session": res, "sessionMethod": method, "sessionParams": params,
	}
	if authed != nil {
		ev[methodAuthenticate] = authed // which login (authenticate) came before the session; not its answer
	}
	if c.opts.AgentCommand != "" {
		ev["command"] = c.opts.AgentCommand // the agent's program, for agents without agentInfo
	}
	c.mirror.event(id, "agent", ev)
	switch method {
	case "session/resume":
		c.r.line(fmt.Sprintf("acp-chat: resumed session %s (history not shown; /load replays it)", id))
	case "session/new":
		c.r.line(fmt.Sprintf("acp-chat: session %s (cwd %s)", id, cwd))
	}
	// Open (or move) the session stream so prompts and permission answers
	// sent from elsewhere (the browser view) reach this chat.
	c.mirror.listen(id, c.remote)
	return nil
}

func (c *Chat) setReplaying(v bool) {
	c.mu.Lock()
	c.replaying = v
	c.mu.Unlock()
}

func (c *Chat) isReplaying() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replaying
}

// clientRequest sends a control request to the agent and mirrors it (with
// the answer) as a clientRequest event, so the debug log shows it.
func (c *Chat) clientRequest(ctx context.Context, conn *acpclient.Conn, method string, params map[string]any) (json.RawMessage, error) {
	var res json.RawMessage
	err := conn.Call(ctx, method, params, &res)
	ev := map[string]any{"method": method, "params": params}
	if err != nil {
		ev["error"] = map[string]any{"message": err.Error()}
	} else {
		ev["result"] = res
	}
	c.mirror.event(c.currentSession(), "clientRequest", ev)
	return res, err
}

const commandHelp = `acp-chat commands:
  /sessions [all]        list the agent's sessions here (or everywhere)
  /resume ID, /load ID   switch to a session (load replays its history)
  /config                show the session's settings
  /mode, /model, /effort, /fast VALUE   change a setting
  /set ID VALUE          change any setting
  /quit                  exit
other /commands go to the agent`

// command runs an acp-chat command. It reports false for lines that are not
// one (including the agent's own slash commands), which go to the agent.
func (c *Chat) command(ctx context.Context, conn *acpclient.Conn, line string) (handled bool, err error) {
	f := strings.Fields(line)
	if len(f) == 0 || !strings.HasPrefix(f[0], "/") {
		return false, nil
	}
	switch name, args := f[0], f[1:]; name {
	case "/help":
		for _, l := range strings.Split(commandHelp, "\n") {
			c.r.line(l)
		}
	case "/sessions":
		c.listSessions(ctx, conn, len(args) == 1 && args[0] == "all")
	case "/resume", "/load":
		if len(args) != 1 {
			c.r.line("  usage: " + name + " SESSION_ID")
			return true, nil
		}
		cwd := c.cwd
		c.mu.Lock()
		if listed, ok := c.listed[args[0]]; ok && listed != "" {
			cwd = listed
		}
		c.mu.Unlock()
		if err := c.openSession(ctx, conn, "session/"+strings.TrimPrefix(name, "/"), args[0], cwd); err != nil {
			c.r.line("  ! " + err.Error())
		}
	case "/config":
		c.showConfig()
	case "/mode", "/model", "/effort", "/fast":
		if len(args) != 1 {
			c.r.line("  usage: " + name + " VALUE")
			return true, nil
		}
		if err := c.setOption(ctx, conn, strings.TrimPrefix(name, "/"), args[0]); err != nil {
			c.r.line("  ! " + err.Error())
		}
	case "/set":
		if len(args) != 2 {
			c.r.line("  usage: /set ID VALUE")
			return true, nil
		}
		if err := c.setOption(ctx, conn, args[0], args[1]); err != nil {
			c.r.line("  ! " + err.Error())
		}
	default:
		return false, nil
	}
	return true, nil
}

// sessionsShown caps how many sessions /sessions prints.
const sessionsShown = 20

func (c *Chat) listSessions(ctx context.Context, conn *acpclient.Conn, all bool) {
	params := map[string]any{"cwd": c.cwd}
	if all {
		params = map[string]any{}
	}
	res, err := c.clientRequest(ctx, conn, "session/list", params)
	if err != nil {
		c.r.line("  ! session/list: " + err.Error())
		return
	}
	var r struct {
		Sessions []struct {
			SessionID string `json:"sessionId"`
			Cwd       string `json:"cwd"`
			Title     string `json:"title"`
			UpdatedAt string `json:"updatedAt"`
		} `json:"sessions"`
	}
	_ = json.Unmarshal(res, &r)
	if len(r.Sessions) == 0 {
		c.r.line("  (no sessions)")
		return
	}
	c.mu.Lock()
	if c.listed == nil {
		c.listed = map[string]string{}
	}
	for _, s := range r.Sessions {
		c.listed[s.SessionID] = s.Cwd
	}
	c.mu.Unlock()
	for i, s := range r.Sessions {
		if i == sessionsShown {
			c.r.line(fmt.Sprintf("  … %d more", len(r.Sessions)-sessionsShown))
			break
		}
		title := []rune(s.Title)
		if len(title) > 60 {
			title = append(title[:59], '…')
		}
		line := fmt.Sprintf("  %s  %s  %s", termSafe(s.SessionID), termSafe(s.UpdatedAt), termSafe(string(title)))
		if all {
			line += "  " + termSafe(s.Cwd)
		}
		c.r.line(line)
	}
}

func (c *Chat) showConfig() {
	c.mu.Lock()
	opts := append([]configOption(nil), c.config...)
	c.mu.Unlock()
	if len(opts) == 0 {
		c.r.line("  (the agent reports no settings)")
		return
	}
	for _, o := range opts {
		c.r.line(termSafe(fmt.Sprintf("  %s = %s (%s)", o.ID, o.current(), strings.Join(o.choices(), ", "))))
	}
}

// Setting ids with an older, dedicated ACP request, and the request key
// naming the session.
const (
	optMode      = "mode"
	optModel     = "model"
	keySessionID = "sessionId"
)

// setOption changes a setting with session/set_config_option, checking the
// value against the agent's choices first; an agent without config options
// can still change its mode with session/set_mode.
func (c *Chat) setOption(ctx context.Context, conn *acpclient.Conn, id, value string) error {
	sid := c.currentSession()
	if id == optMode {
		c.mu.Lock()
		c.settingMode = value
		c.mu.Unlock()
		defer func() {
			c.mu.Lock()
			c.settingMode = ""
			c.mu.Unlock()
		}()
	}
	opt, ok, hasConfig := c.configByID(id)
	// Agents without config options may still change mode and model with
	// the older session/set_mode and session/set_model.
	if !hasConfig && (id == optMode || id == optModel) {
		method, key := "session/set_mode", "modeId"
		if id == optModel {
			method, key = "session/set_model", "modelId"
		}
		if _, err := c.clientRequest(ctx, conn, method, map[string]any{keySessionID: sid, key: value}); err != nil {
			return fmt.Errorf("%s: %w", method, err)
		}
		c.r.line(termSafe("  ⚙ " + id + " → " + value))
		return nil
	}
	if !ok {
		return fmt.Errorf("the agent has no %q setting (see /config)", termSafe(id))
	}
	params := map[string]any{"sessionId": sid, "configId": id, "value": value}
	if opt.Type == "boolean" {
		b, ok := parseBool(value)
		if !ok {
			return fmt.Errorf("%s is on or off (got %q)", id, termSafe(value))
		}
		params["type"], params["value"] = "boolean", b
	} else if ch := opt.choices(); len(ch) > 0 {
		found := false
		for _, v := range ch {
			found = found || v == value
		}
		if !found {
			return errors.New(termSafe(fmt.Sprintf("unknown %s %q (choices: %s)", id, value, strings.Join(ch, ", "))))
		}
	}
	res, err := c.clientRequest(ctx, conn, "session/set_config_option", params)
	if err != nil {
		return fmt.Errorf("session/set_config_option: %w", err)
	}
	c.setConfig(res)
	c.r.line(termSafe(fmt.Sprintf("  ⚙ %s → %s", id, value)))
	return nil
}
