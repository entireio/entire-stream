package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// SessionInfo is one selectable source session.
type SessionInfo struct {
	Ref     Ref
	Cwd     string
	Title   string
	State   string
	Updated time.Time
}

// Sessions discovers selectable sessions: threads loaded in the shared
// Codex daemon and Claude sessions the hooks have seen. A provider that
// cannot be reached is reported in errs; the other is still listed.
func Sessions(ctx context.Context) (out []SessionInfo, errs []error) {
	codex, err := codexSessions(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("codex: %w", err))
	}
	out = append(out, codex...)
	claude, err := ClaudeSessions()
	if err != nil {
		errs = append(errs, fmt.Errorf("claude: %w", err))
	}
	for _, d := range claude {
		out = append(out, SessionInfo{Ref: Ref{Provider: providerClaude, ID: d.SessionID}, Cwd: d.Cwd,
			State: "last hook " + d.LastEvent, Updated: d.LastHook})
	}
	sortBy(out, func(a, b SessionInfo) bool { return a.Updated.After(b.Updated) })
	return out, errs
}

func codexSessions(ctx context.Context) ([]SessionInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	info, err := codexDaemon(ctx)
	if err != nil {
		return nil, err
	}
	c, err := dialCodex(ctx, info.SocketPath, nil)
	if err != nil {
		return nil, err
	}
	defer c.close()
	if err := c.initialize(ctx); err != nil {
		return nil, err
	}
	loaded, err := codexLoaded(ctx, c)
	if err != nil {
		return nil, err
	}
	var out []SessionInfo
	for id := range loaded {
		si := SessionInfo{Ref: Ref{Provider: providerCodex, ID: id}, State: "loaded"}
		if res, err := c.call(ctx, "thread/read", map[string]any{fieldThreadID: id, "includeTurns": false}); err == nil {
			var r struct {
				Thread struct {
					Cwd       string  `json:"cwd"`
					Name      *string `json:"name"`
					Preview   string  `json:"preview"`
					UpdatedAt int64   `json:"updatedAt"`
					Status    struct {
						Type        string   `json:"type"`
						ActiveFlags []string `json:"activeFlags"`
					} `json:"status"`
				} `json:"thread"`
			}
			decodeLenient(res, &r)
			t := r.Thread
			si.Cwd, si.Title = t.Cwd, t.Preview
			if t.Name != nil && *t.Name != "" {
				si.Title = *t.Name
			}
			si.State = firstNonEmpty(codexState(t.Status.Type, t.Status.ActiveFlags), t.Status.Type)
			if t.UpdatedAt > 0 {
				si.Updated = time.Unix(t.UpdatedAt, 0)
			}
		} else {
			si.Title = "(no saved turn yet)"
		}
		out = append(out, si)
	}
	return out, nil
}

// List prints the selectable sessions; unreachable providers are noted.
func List(ctx context.Context, w io.Writer) {
	all, errs := Sessions(ctx)
	for _, err := range errs {
		fmt.Fprintln(w, "note:", err)
	}
	for _, s := range all {
		fmt.Fprintf(w, "%-46s %-22s %-16s %s  %s\n", s.Ref, oneLine(s.State, 22), ago(s.Updated), oneLine(s.Title, 50), s.Cwd)
	}
	if len(all) == 0 {
		fmt.Fprintln(w, "no sessions found (Codex: threads loaded in the shared daemon; Claude: sessions seen by the hooks after `setup claude`)")
	}
}

// FindRef resolves a session argument to start a stream: codex:<id> or
// claude:<id> as given, or a bare id looked up as a running stream, then a
// Claude session seen by the hooks, then a thread loaded in the Codex daemon
// (Claude first, so a Claude id never queries the daemon).
func FindRef(ctx context.Context, s string) (Ref, error) {
	if strings.Contains(s, ":") {
		return ParseRef(s)
	}
	if ref, ok := runningRef(s); ok {
		return ref, nil
	}
	if _, err := readDiscovery(s); err == nil {
		return Ref{Provider: providerClaude, ID: s}, nil
	}
	codex, err := codexSessions(ctx)
	for _, c := range codex {
		if c.Ref.ID == s {
			return c.Ref, nil
		}
	}
	msg := fmt.Sprintf("no session %s found: not a Claude session seen by the hooks (`entire stream setup claude`, then use the session once) "+
		"and not a thread loaded in the shared Codex daemon; or pass claude:<id> or codex:<id>", s)
	if err != nil {
		msg += fmt.Sprintf(" (codex: %v)", err)
	}
	return Ref{}, errors.New(msg)
}

// RunningRef resolves a session argument to stop a stream: codex:<id> or
// claude:<id> as given, or a bare id with a stream entry in the run directory.
func RunningRef(s string) (Ref, error) {
	if strings.Contains(s, ":") {
		return ParseRef(s)
	}
	if ref, ok := runningRef(s); ok {
		return ref, nil
	}
	return Ref{}, fmt.Errorf("no running stream for %s", s)
}

// runningRef finds the one provider with a stream entry for id.
func runningRef(id string) (Ref, bool) {
	var found []Ref
	for _, p := range []string{providerClaude, providerCodex} {
		ref := Ref{Provider: p, ID: id}
		if path, err := socketPath(ref); err == nil {
			if _, err := os.Stat(path); err == nil {
				found = append(found, ref)
			}
		}
	}
	if len(found) != 1 {
		return Ref{}, false
	}
	return found[0], true
}
