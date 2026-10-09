package stream

// Claude Code capture: hooks are read triggers and lifecycle signals, the
// session's JSONL transcript is the content. The foreground stream reads
// complete new lines from an in-memory offset, starting with the next
// prompt; hooks reach it through the stream's control socket.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Read timing validated in T2: tool records land shortly after the hook;
// at turn end the transcript keeps growing for a moment after Stop.
const (
	claudeReadDelay   = 300 * time.Millisecond
	claudeSettleQuiet = 400 * time.Millisecond
	claudeSettleMax   = 3 * time.Second
	// claudeReadLimit bounds one read of new transcript bytes.
	claudeReadLimit = 64 << 20
)

// claudeForward lists the transcript record types that carry the chat;
// attachments (prompt snapshots, tool listings), mode and title records
// are not uploaded.
var claudeForward = map[string]bool{"user": true, "assistant": true, "system": true}

type claudeSource struct {
	id         string
	transcript string
	cwd        string
	version    string
	hooks      <-chan json.RawMessage
	hooksOver  <-chan struct{}
}

// ClaudeDiscovery is what the hook command records for each session.
type ClaudeDiscovery struct {
	SessionID      string    `json:"sessionId"`
	TranscriptPath string    `json:"transcriptPath"`
	Cwd            string    `json:"cwd"`
	FirstSeen      time.Time `json:"firstSeen"`
	LastHook       time.Time `json:"lastHook"`
	LastEvent      string    `json:"lastEvent"`
}

func newClaudeSource(id, transcript string) (*claudeSource, error) {
	s := &claudeSource{id: id}
	d, err := readDiscovery(id)
	switch {
	case err == nil:
		s.transcript, s.cwd = d.TranscriptPath, d.Cwd
	case transcript == "":
		return nil, fmt.Errorf("session claude:%s has not been seen by the entire-stream hooks. Run `entire session stream setup claude`, "+
			"then use the session once (running sessions load the hooks; one started earlier can also be passed with --transcript <path>)", id)
	}
	if transcript != "" {
		s.transcript = transcript
	}
	if s.transcript == "" {
		return nil, fmt.Errorf("no transcript path known for Claude session %s", id)
	}
	sid, cwd, ver, err := transcriptIdentity(s.transcript)
	if err != nil {
		return nil, err
	}
	if sid != "" && sid != id {
		return nil, fmt.Errorf("transcript %s belongs to Claude session %s, not %s", s.transcript, sid, id)
	}
	if sid == "" && strings.TrimSuffix(filepath.Base(s.transcript), ".jsonl") != id {
		return nil, fmt.Errorf("cannot confirm transcript %s belongs to Claude session %s", s.transcript, id)
	}
	if s.cwd == "" {
		s.cwd = cwd
	}
	s.version = ver
	return s, nil
}

// transcriptIdentity reads the session id, cwd and Claude version from
// the transcript's last records ("" when it has none yet).
func transcriptIdentity(path string) (sessionID, cwd, version string, err error) {
	f, err := os.Open(path) //nolint:gosec // G304: the transcript the user selected (or the hook reported)
	if errors.Is(err, os.ErrNotExist) {
		return "", "", "", nil // created at the first prompt
	}
	if err != nil {
		return "", "", "", fmt.Errorf("transcript: %w", err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return "", "", "", fmt.Errorf("transcript: %w", err)
	}
	const tail = 256 << 10
	if fi.Size() > tail {
		if _, err := f.Seek(fi.Size()-tail, io.SeekStart); err != nil {
			return "", "", "", fmt.Errorf("transcript: %w", err)
		}
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return "", "", "", fmt.Errorf("transcript: %w", err)
	}
	for _, line := range bytes.Split(b, []byte("\n")) {
		var r struct {
			SessionID string `json:"sessionId"`
			Cwd       string `json:"cwd"`
			Version   string `json:"version"`
		}
		if json.Unmarshal(line, &r) == nil && r.SessionID != "" {
			sessionID, cwd, version = r.SessionID, r.Cwd, firstNonEmpty(r.Version, version)
		}
	}
	return sessionID, cwd, version, nil
}

func (s *claudeSource) run(ctx context.Context, st *Status, emit func(Record)) error {
	r := &transcriptReader{path: s.transcript, session: s.id}
	if err := r.start(); err != nil {
		return err
	}
	// One attachment boundary for both inputs: hooks queued while the stream
	// was being set up belong to turns that began before it, like the
	// transcript bytes behind the offset. Neither is forwarded.
	if n := drainHooks(s.hooks); n > 0 {
		st.event("INFO", "attach", fmt.Sprintf("%d hook(s) from before attachment ignored", n))
	}
	st.update(func(v *View) {
		v.Source, v.Stream = "hook receiver ready (not proof that Claude is running)", StreamWaiting
	})
	st.event("INFO", "attach", "waiting for the next prompt in Claude")

	var (
		// prompt_ids submitted since attaching ("?" when a hook had none):
		// forwarding starts at the first of their records, so a later prompt
		// neither discards an earlier eligible turn nor waits for a record of
		// one that never appears. Not needed once forwarding has started.
		eligible = map[string]bool{}
		current  string // prompt_id of the latest turn, for rejecting stale lifecycle hooks
		timer    = time.NewTimer(time.Hour)
		pending  bool // a delayed read is scheduled
	)
	timer.Stop()
	read := func() error {
		recs, err := r.read(eligible)
		if r.started {
			eligible = nil
		}
		for _, rec := range recs {
			emit(rec)
		}
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.hooksOver:
			return errors.New("hooks arrived faster than they could be processed; stream incomplete")
		case <-timer.C:
			pending = false
			if err := read(); err != nil {
				return err
			}
		case raw := <-s.hooks:
			var h struct {
				Event            string `json:"hook_event_name"`
				SessionID        string `json:"session_id"`
				PromptID         string `json:"prompt_id"`
				NotificationType string `json:"notification_type"`
				ToolName         string `json:"tool_name"`
				Prompt           string `json:"prompt"`
			}
			if json.Unmarshal(raw, &h) != nil || h.SessionID != s.id {
				continue // not ours: never attributed to this session
			}
			st.update(func(v *View) { v.LastSourceAt = time.Now() })
			// A terminal signal of an earlier turn (a late Stop, an idle
			// notification) must not end the current one.
			stale := h.PromptID != "" && current != "" && h.PromptID != current &&
				(h.Event == hookStop || h.Event == hookStopFailure || (h.Event == hookNotification && h.NotificationType == "idle_prompt"))
			if stale {
				st.event("INFO", "hook "+h.Event, "from an earlier turn: ignored")
				continue
			}
			terminal := false
			switch h.Event {
			case "UserPromptSubmit":
				current = firstNonEmpty(h.PromptID, "?")
				if !r.started {
					if len(eligible) == 0 {
						st.update(func(v *View) { v.Stream = StreamStreaming })
					}
					eligible[current] = true
				}
				st.setSession("turn active")
			case "PermissionRequest":
				st.setSession("waiting for approval")
			case hookNotification:
				switch h.NotificationType {
				case "permission_prompt":
					st.setSession("waiting for approval")
				case "idle_prompt":
					st.setSession(sessionIdle)
					terminal = true
				}
			case "PostToolBatch", "PostToolUse", "PostToolUseFailure", "PermissionDenied":
				st.setSession("turn active")
			case hookStop:
				st.setSession(sessionIdle)
				terminal = true
			case hookStopFailure:
				st.setSession(sessionFailed)
				terminal = true
			case hookSessionEnd:
				st.setSession("ended")
				terminal = true
			}
			if terminal {
				// Final records first: wait for the transcript to settle,
				// read, then forward the terminal state.
				if pending {
					timer.Stop()
					pending = false
				}
				waitSettled(ctx, s.transcript, claudeSettleQuiet, claudeSettleMax)
				if err := read(); err != nil {
					return err
				}
				// A streamed turn's record still unfinished after the bounded
				// settle is missing from what the terminal hook would close:
				// fail instead of reporting a clean end. The only excluded
				// tail is the line already partial at attach (r.skip: it has
				// not completed since); anything after it, once a prompt was
				// submitted, may be an eligible record.
				if (r.started || len(eligible) > 0) && !r.skip && r.unfinished() > 0 {
					return fmt.Errorf("the final transcript record was still incomplete (%d bytes, no newline) %s after %s; stream incomplete",
						r.unfinished(), claudeSettleMax, h.Event)
				}
			} else if !pending {
				timer.Reset(claudeReadDelay)
				pending = true
			}
			if r.started || len(eligible) > 0 {
				preview := h.ToolName
				if h.Prompt != "" {
					preview = h.Prompt
				}
				emit(Record{Kind: "claude.hook", Payload: raw, ObservedAt: time.Now(), Label: "hook " + h.Event, Preview: preview})
			}
			if h.Event == hookSessionEnd {
				return errSourceEnded
			}
		}
	}
}

// transcriptReader reads complete new JSONL lines from an in-memory offset.
type transcriptReader struct {
	path    string
	session string
	offset  int64
	file    os.FileInfo // identity of the file being read
	skip    bool        // the first line completes one written before attach
	started bool        // the boundary's prompt record was found
}

// start sets the boundary at the current end of the transcript.
func (r *transcriptReader) start() error {
	fi, err := os.Stat(r.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil // nothing yet: everything that appears is new
	}
	if err != nil {
		return fmt.Errorf("transcript: %w", err)
	}
	r.offset, r.file = fi.Size(), fi
	if fi.Size() > 0 {
		f, err := os.Open(r.path)
		if err != nil {
			return fmt.Errorf("transcript: %w", err)
		}
		defer f.Close()
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, fi.Size()-1); err == nil && last[0] != '\n' {
			r.skip = true
		}
	}
	return nil
}

// unfinished returns how many bytes after the offset do not yet form a
// complete line.
func (r *transcriptReader) unfinished() int64 {
	fi, err := os.Stat(r.path)
	if err != nil || fi.Size() <= r.offset {
		return 0
	}
	return fi.Size() - r.offset
}

// read returns the forwardable records appended since the last read. Until
// a prompt was submitted after attaching (eligible), records only advance
// the offset; forwarding starts at the first user record of one of them.
func (r *transcriptReader) read(eligible map[string]bool) ([]Record, error) {
	f, err := os.Open(r.path)
	if errors.Is(err, os.ErrNotExist) && r.file == nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("transcript: %w", err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("transcript: %w", err)
	}
	if r.file != nil && !os.SameFile(r.file, fi) {
		return nil, fmt.Errorf("transcript %s was replaced; stream incomplete (restart to begin a new stream)", r.path)
	}
	r.file = fi
	if fi.Size() < r.offset {
		return nil, fmt.Errorf("transcript %s shrank from %d to %d bytes; stream incomplete (restart to begin a new stream)", r.path, r.offset, fi.Size())
	}
	if fi.Size()-r.offset > claudeReadLimit {
		return nil, fmt.Errorf("transcript grew by %d bytes at once, over the %d byte read limit; stream incomplete", fi.Size()-r.offset, claudeReadLimit)
	}
	buf := make([]byte, fi.Size()-r.offset)
	n, err := f.ReadAt(buf, r.offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("transcript: %w", err)
	}
	buf = buf[:n]
	end := bytes.LastIndexByte(buf, '\n')
	if end < 0 {
		return nil, nil // only a partial line so far: keep it for later
	}
	var out []Record
	sc := bufio.NewScanner(bytes.NewReader(buf[:end+1]))
	sc.Buffer(nil, len(buf)+1)
	now := time.Now()
	for sc.Scan() {
		line := sc.Bytes()
		if r.skip {
			r.skip = false
			continue
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var rec struct {
			Type        string `json:"type"`
			SessionID   string `json:"sessionId"`
			PromptID    string `json:"promptId"`
			IsSidechain bool   `json:"isSidechain"`
			Message     struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &rec) != nil {
			return out, fmt.Errorf("transcript: unparsable line at offset %d; stream incomplete", r.offset)
		}
		if (!r.started && len(eligible) == 0) || !claudeForward[rec.Type] || rec.IsSidechain || (rec.SessionID != "" && rec.SessionID != r.session) {
			continue
		}
		if !r.started {
			// Records before the new prompt's own (late writes of a turn
			// that was running at attach) are not part of the stream.
			if rec.Type != "user" || (!eligible["?"] && !eligible[rec.PromptID]) {
				continue
			}
			r.started = true
		}
		if len(line) > maxRecordBytes {
			return out, fmt.Errorf("transcript record of %d bytes exceeds the %d byte limit; stream incomplete", len(line), maxRecordBytes)
		}
		out = append(out, Record{Kind: "claude.transcript", Payload: append(json.RawMessage(nil), line...), ObservedAt: now,
			Label: "transcript " + rec.Type, Preview: claudePreview(rec.Message.Content)})
	}
	r.offset += int64(end + 1)
	return out, nil
}

// claudePreview is a short text or tool name from a message's content.
func claudePreview(c json.RawMessage) string {
	var s string
	if json.Unmarshal(c, &s) == nil {
		return s
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
		Name string `json:"name"`
	}
	decodeLenient(c, &blocks) // a preview only
	for _, b := range blocks {
		switch b.Type {
		case "text":
			return b.Text
		case "tool_use":
			return "tool " + b.Name
		case "tool_result":
			return "tool result"
		}
	}
	return ""
}

// waitSettled waits, at most limit, until the file has not grown for quiet
// and ends with a complete line. It reports whether it settled; the caller
// checks for an unfinished record after its read.
func waitSettled(ctx context.Context, path string, quiet, limit time.Duration) bool {
	deadline := time.Now().Add(limit)
	last, since := int64(-2), time.Now()
	for time.Now().Before(deadline) {
		size, complete := int64(-1), true
		if fi, err := os.Stat(path); err == nil {
			size = fi.Size()
			complete = endsWithNewline(path, size)
		}
		if size != last {
			last, since = size, time.Now()
		} else if complete && time.Since(since) >= quiet {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(50 * time.Millisecond):
		}
	}
	return false
}

func endsWithNewline(path string, size int64) bool {
	if size <= 0 {
		return true
	}
	f, err := os.Open(path) //nolint:gosec // G304: the selected transcript
	if err != nil {
		return true
	}
	defer f.Close()
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, size-1); err != nil {
		return true
	}
	return b[0] == '\n'
}

// drainHooks discards hooks already queued, returning how many.
func drainHooks(hooks <-chan json.RawMessage) int {
	n := 0
	for {
		select {
		case <-hooks:
			n++
		default:
			return n
		}
	}
}

// ---- discovery and the hook command ----

func discoveryPath(id string) (string, error) {
	dir, err := RunDir()
	if err != nil {
		return "", err
	}
	if filepath.Base(id) != id || id == "" {
		return "", fmt.Errorf("invalid session id %q", id)
	}
	return filepath.Join(dir, "claude", id+".json"), nil
}

func readDiscovery(id string) (ClaudeDiscovery, error) {
	var d ClaudeDiscovery
	p, err := discoveryPath(id)
	if err != nil {
		return d, err
	}
	b, err := os.ReadFile(p) //nolint:gosec // G304: a file in the private run directory, named by a validated id
	if err != nil {
		return d, fmt.Errorf("discovery record: %w", err)
	}
	if err := json.Unmarshal(b, &d); err != nil {
		return d, fmt.Errorf("discovery record %s: %w", p, err)
	}
	return d, nil
}

// ClaudeSessions lists sessions the hooks have seen, newest hook first.
func ClaudeSessions() ([]ClaudeDiscovery, error) {
	dir, err := RunDir()
	if err != nil {
		return nil, err
	}
	paths, err := filepath.Glob(filepath.Join(dir, providerClaude, "*.json"))
	if err != nil {
		return nil, fmt.Errorf("list Claude sessions: %w", err)
	}
	var out []ClaudeDiscovery
	for _, p := range paths {
		var d ClaudeDiscovery
		if b, err := os.ReadFile(p); err == nil && json.Unmarshal(b, &d) == nil && d.SessionID != "" { //nolint:gosec // G304: run directory
			out = append(out, d)
		}
	}
	sortBy(out, func(a, b ClaudeDiscovery) bool { return a.LastHook.After(b.LastHook) })
	return out, nil
}

// Hook is the Claude Code hook command. It records the session for
// discovery and hands the hook JSON to the session's stream, if one runs.
// It never prints, never decides anything and returns promptly; network
// delivery happens in the stream, never here.
func Hook(stdin io.Reader) {
	raw, err := io.ReadAll(io.LimitReader(stdin, maxRecordBytes))
	if err != nil {
		return
	}
	var h struct {
		Event          string `json:"hook_event_name"`
		SessionID      string `json:"session_id"`
		TranscriptPath string `json:"transcript_path"`
		Cwd            string `json:"cwd"`
	}
	if json.Unmarshal(raw, &h) != nil || h.SessionID == "" {
		return
	}
	recordDiscovery(h.SessionID, h.TranscriptPath, h.Cwd, h.Event)
	path, err := socketPath(Ref{Provider: providerClaude, ID: h.SessionID})
	if err != nil {
		return
	}
	if _, err := os.Stat(path); err != nil {
		return // no stream for this session
	}
	// Bounded and ignored on failure: a hook must never hold up or fail the
	// user's session. A stream that misses hooks reports its own state.
	_, _ = ask(path, controlRequest{Op: "hook", Payload: raw}, 500*time.Millisecond) //nolint:errcheck // see above
}

func recordDiscovery(id, transcript, cwd, event string) {
	p, err := discoveryPath(id)
	if err != nil {
		return
	}
	if event == hookSessionEnd {
		_ = os.Remove(p)
		return
	}
	// Best effort: discovery is a convenience for the picker; a hook never fails.
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return
	}
	d, err := readDiscovery(id)
	if err != nil {
		d = ClaudeDiscovery{} // first sighting, or an unreadable record replaced below
	}
	now := time.Now()
	if d.FirstSeen.IsZero() {
		d.FirstSeen = now
	}
	d.SessionID, d.LastHook, d.LastEvent = id, now, event
	if transcript != "" {
		d.TranscriptPath = transcript
	}
	if cwd != "" {
		d.Cwd = cwd
	}
	tmp := p + ".tmp"
	if os.WriteFile(tmp, encodeJSON(d), 0o600) != nil {
		return
	}
	if os.Rename(tmp, p) != nil {
		_ = os.Remove(tmp)
	}
}
