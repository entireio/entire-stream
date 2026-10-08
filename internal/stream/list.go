package stream

import (
	"context"
	"fmt"
	"io"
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
