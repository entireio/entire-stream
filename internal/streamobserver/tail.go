package streamobserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

func (w *watched) readChanges(ctx context.Context, out *sink) (result readResult, err error) {
	start := w.offset
	defer func() { result.advanced = w.offset > start }()
	f, err := w.store.OpenRead(w.name)
	if errors.Is(err, os.ErrNotExist) {
		// An empty/missing transcript must not require a permanent retry timer just
		// to end a session. Future creation still wakes the directory watch.
		return result, w.finish(ctx, out)
	}
	if err != nil {
		return result, fmt.Errorf("open transcript: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return result, fmt.Errorf("stat transcript: %w", err)
	}
	if info.Size() < w.offset || (w.replaying && info.Size() < w.replayUntil) || (w.fileInfo != nil && !os.SameFile(w.fileInfo, info)) {
		return result, errors.New("transcript replaced or truncated; restart observer to replay it")
	}
	w.fileInfo = info
	if _, err := f.Seek(w.offset, io.SeekStart); err != nil {
		return result, fmt.Errorf("seek transcript: %w", err)
	}
	reader := bufio.NewReader(io.LimitReader(f, maxLineBytes))
	for range 128 {
		if w.replaying && w.offset >= w.replayUntil {
			if err := w.endReplay(ctx, out); err != nil {
				return result, err
			}
		}
		line, err := reader.ReadBytes('\n')
		if w.skipping && (err == nil || errors.Is(err, io.EOF)) {
			// The rest of a record over the limit: discard it up to its newline.
			w.offset += int64(len(line))
			if err == nil {
				w.skipping = false
				continue
			}
			result.more = w.offset < info.Size()
			result.partial = !result.more
			return result, nil
		}
		if errors.Is(err, io.EOF) {
			if len(line) >= maxLineBytes {
				// One record over the limit (Pi images) must not stop every
				// session: skip it, visibly.
				w.offset += int64(len(line))
				w.skipping = true
				result.more = true
				if w.skip != nil {
					return result, w.skip(ctx)
				}
				return result, nil
			}
			// A read-window boundary is not EOF: drain that backlog even if no more
			// notifications arrive. An incomplete EOF record gets bounded retries,
			// then sleeps until a new write (never parse or advance past partial JSON).
			result.more = w.offset+int64(len(line)) < info.Size()
			result.partial = len(line) > 0
			if !result.more && !result.partial {
				return result, w.finish(ctx, out)
			}
			return result, nil
		}
		if err != nil {
			return result, fmt.Errorf("read transcript: %w", err)
		}
		updates, err := w.decode(line)
		if err != nil {
			return result, err
		}
		if w.claudeChild() && w.childFinished && len(updates) > 0 {
			// Stop hooks may keep an agent going; resumed agents can also append
			// to the same transcript. A stop is not permission to ignore future
			// writes. Metadata-only hook progress does not reopen the child.
			if err := w.reportState(ctx, out, stateRunning); err != nil {
				return result, err
			}
			w.childFinished = false
			// A new stop may already describe this resumed work's pending flush.
			if w.pendingEnd == "" {
				w.failed = false
			}
		}
		var identity struct {
			UUID string `json:"uuid"`
		}
		if err := json.Unmarshal(line, &identity); err != nil {
			return result, fmt.Errorf("decode record identity: %w", err)
		}
		for _, u := range updates {
			if identity.UUID != "" {
				meta, ok := u["_meta"].(object)
				if !ok {
					meta = object{}
				}
				meta["entire"] = object{"recordId": identity.UUID}
				u["_meta"] = meta
			}
			if err := out.update(ctx, w.id, u); err != nil {
				return result, err
			}
			w.turnEnded = false
		}
		w.offset += int64(len(line))
		if w.pendingEnd != "" && !w.endAfter.IsZero() {
			w.endAfter = time.Now().Add(endQuietWindow)
		}
	}
	result.more = true
	return result, nil
}

func (w *watched) endReplay(ctx context.Context, out *sink) error {
	if !w.replaying {
		return nil
	}
	if err := out.update(ctx, w.id, infoEvent("replay", object{"state": "end"})); err != nil {
		return err
	}
	w.replaying = false
	return nil
}

func (w *watched) finish(ctx context.Context, out *sink) error {
	if w.pendingEnd == "" || time.Now().Before(w.endAfter) {
		return nil
	}
	if w.pendingEnd == eventSubagentStop && w.childFinished {
		w.pendingEnd = ""
		return nil
	}
	if err := w.endReplay(ctx, out); err != nil {
		return err
	}
	if w.beforeEnd != nil {
		if err := w.beforeEnd(ctx); err != nil {
			return err
		}
	}
	// A session end right after its turn's end (nothing read since) closes
	// without ending that turn twice.
	if w.pendingEnd != eventSessionEnd || !w.turnEnded {
		if err := out.update(ctx, w.id, infoEvent("turnEnd", object{"stopReason": w.stopReason(w.failed)})); err != nil {
			return err
		}
		w.turnEnded, w.turnOpen = true, false
	}
	if w.pendingEnd == eventSubagentStop {
		state := statusCompleted
		if w.failed {
			state = statusFailed
		}
		if err := w.reportState(ctx, out, state); err != nil {
			return err
		}
		w.childFinished = true
	}
	if w.pendingEnd == eventSessionEnd {
		if err := out.post(ctx, w.id, object{fieldJSONRPC: rpcVersion, fieldMethod: "session/close", fieldParams: object{fieldSessionID: w.id}}); err != nil {
			return err
		}
		w.ended = true
	}
	w.pendingEnd = ""
	return nil
}

// stopReason is a turn end's ACP stopReason. A Pi answer stopped with Esc
// is recorded as aborted: the turn was cancelled.
func (w *watched) stopReason(failed bool) string {
	switch {
	case failed:
		return stopError
	case w.pi != nil && w.pi.lastStop == "aborted":
		return statusCancelled
	}
	return "end_turn"
}
