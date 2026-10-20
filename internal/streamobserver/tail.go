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
				// One record over the limit must not stop every session:
				// skip it, visibly.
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
		updates, err := decodeLine(line)
		if err != nil {
			return result, err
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
	if err := w.endReplay(ctx, out); err != nil {
		return err
	}
	// A session end right after its turn's end (nothing read since) closes
	// without ending that turn twice.
	if w.pendingEnd != eventSessionEnd || !w.turnEnded {
		reason := "end_turn"
		if w.failed {
			reason = "error"
		}
		if err := out.update(ctx, w.id, infoEvent("turnEnd", object{"stopReason": reason})); err != nil {
			return err
		}
		w.turnEnded = true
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
