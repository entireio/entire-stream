package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

// ProbeCodex attaches to a Codex thread like the observer does and writes
// every message the daemon sends, unfiltered, as JSONL (one
// {"t","dir","msg"} object per line). It is the T1 evidence tool and the
// source of the Codex fixtures; it never answers server requests.
func ProbeCodex(ctx context.Context, threadID string, out io.Writer) error {
	info, err := codexDaemon(ctx)
	if err != nil {
		return err
	}
	var mu sync.Mutex
	write := func(dir string, raw json.RawMessage) {
		mu.Lock()
		defer mu.Unlock()
		b := encodeJSON(map[string]any{"t": time.Now().UTC().Format(time.RFC3339Nano), "dir": dir, "msg": raw})
		if _, err := out.Write(append(b, '\n')); err != nil {
			fmt.Fprintln(os.Stderr, "probe: write:", err)
		}
	}
	c, err := dialCodex(ctx, info.SocketPath, func(raw []byte, _ rpcMsg) { write("in", raw) })
	if err != nil {
		return err
	}
	defer c.close()
	if err := c.initialize(ctx); err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	loaded, err := c.call(cctx, "thread/loaded/list", map[string]any{})
	if err != nil {
		return err
	}
	write("loaded", loaded)
	if threadID == "" {
		recent, err := c.call(cctx, "thread/list", map[string]any{"limit": 10})
		if err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "daemon %s (cli %s)\nloaded: %s\nrecent: %s\n", info.AppServerVersion, info.CLIVersion, loaded, recent)
		return nil
	}
	res, err := c.call(cctx, "thread/resume", map[string]any{fieldThreadID: threadID, "excludeTurns": true})
	if err != nil {
		return err
	}
	write("resume", res)
	fmt.Fprintf(os.Stderr, "attached to %s; Ctrl-C unsubscribes\n", threadID)
	select {
	case <-ctx.Done():
	case <-c.done:
		return fmt.Errorf("daemon connection ended: %w", c.err)
	}
	uctx, ucancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer ucancel()
	r, err := c.call(uctx, "thread/unsubscribe", map[string]any{fieldThreadID: threadID})
	write("unsubscribe", json.RawMessage(strings.TrimSpace(fmt.Sprintf(`{"result":%s,"error":%q}`, orNull(r), errText(err)))))
	return err
}

func orNull(b json.RawMessage) string {
	if len(b) == 0 {
		return "null"
	}
	return string(b)
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
