package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/entireapi"
)

// errMismatch is --check's error when the snapshot does not match.
var errMismatch = errors.New("the snapshot does not match the transcript")

// The parts of the viewer stream's snapshot frame the check reads.
type (
	snapshot struct {
		Session struct {
			SessionID    string          `json:"sessionId"`
			StreamID     string          `json:"streamId"`
			State        string          `json:"state"`
			CloseReason  string          `json:"closeReason"`
			MessageCount int             `json:"messageCount"`
			Open         json.RawMessage `json:"open"`
		} `json:"session"`
		Messages []snapMessage `json:"messages"`
	}
	snapMessage struct {
		ID        string     `json:"id"`
		Role      string     `json:"role"`
		Content   string     `json:"content"`
		Position  int        `json:"position"`
		ToolCalls []snapTool `json:"toolCalls"`
	}
	snapTool struct {
		ID     string          `json:"id"`
		Name   string          `json:"name"`
		Input  json.RawMessage `json:"input"`
		Result *struct {
			Type   string `json:"type"` // "text" for success, "error"
			Output string `json:"output"`
			Error  string `json:"error"`
		} `json:"result"`
	}
)

// expectation is what the snapshot must show for a transcript: the fold of
// its records in creation order, which equals transcript.Convert.
type expectation struct {
	order []string                   // every message ID (fold key), in creation order
	lines map[string]transcript.Line // the Convert line of each visible message
}

// checkSnapshot compares session's snapshot on the server with the
// transcript file, redacted as the stream redacts it; see docs/specs/claude-stream-plan.md (phase 4) for
// the rules. It prints what it compared and returns errMismatch on a
// difference.
func checkSnapshot(ctx context.Context, o options, creds *entireapi.Resolver, out io.Writer) error {
	src, err := readTranscripts(o.transcripts)
	if err != nil {
		return err
	}
	// The stream redacts each line before the adapter reads it, as
	// checkpoints redact the transcript: compare with the redacted one.
	redacted, err := redact.JSONLBytes(src)
	if err != nil {
		return fmt.Errorf("redact the transcript: %w", err)
	}
	want, err := expect(redacted.Bytes(), o.agent)
	if err != nil {
		return err
	}
	raw, err := fetchSnapshot(ctx, creds, o.session)
	if err != nil {
		return err
	}
	var snap snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("decode the snapshot: %w", err)
	}
	fails := compareSnapshot(snap, want, !o.expectOpen, out)

	fmt.Fprintf(out, "session %s, stream %s, %s/%s, open %s\n", snap.Session.SessionID, snap.Session.StreamID,
		snap.Session.State, snap.Session.CloseReason, compactJSON(snap.Session.Open))
	fmt.Fprintf(out, "fold messages %d (= session.messageCount %d), Convert lines %d, snapshot messages %d\n",
		len(want.order), snap.Session.MessageCount, len(want.lines), len(snap.Messages))
	for _, f := range fails {
		fmt.Fprintln(out, "FAIL", f)
	}
	if len(fails) > 0 {
		return errMismatch
	}
	fmt.Fprintln(out, "MATCH")
	return nil
}

// readTranscripts is each path's complete lines, in order: what a stream
// of them sends.
func readTranscripts(paths []string) ([]byte, error) {
	var all []byte
	for _, p := range paths {
		src, err := readTranscript(p)
		if err != nil {
			return nil, err
		}
		all = append(all, src...)
	}
	return all, nil
}

// readTranscript reads path up to its last complete line: what a stream
// sends.
func readTranscript(path string) ([]byte, error) {
	src, err := os.ReadFile(path) //nolint:gosec // the --transcript path the developer chose
	if err != nil {
		return nil, fmt.Errorf("read the transcript: %w", err)
	}
	return src[:bytes.LastIndexByte(src, '\n')+1], nil
}

// expect folds a's adapter's records of src line by line, as sessionsource
// feeds them, and checks the fold against transcript.Convert.
func expect(src []byte, a agent) (expectation, error) {
	opts := transcript.Options{Agent: a.label}
	exported := src
	if a.export != nil {
		exported = a.export(src)
	}
	converted, err := transcript.Convert(exported, opts)
	if err != nil {
		return expectation{}, fmt.Errorf("convert the transcript: %w", err)
	}
	folder := transcript.NewFolder(opts)
	adapter := a.adapter()
	e := expectation{lines: map[string]transcript.Line{}}
	seen := map[string]bool{}
	// entire-api folds with the CLI it pins, which knows no anchor op: it
	// stores an anchor record but makes no message of it, and skips the
	// records that target an id only an anchor introduced until a message
	// record takes the id (entire-api's livesession unknownRecord and
	// View.foldable). So an anchor line is Convert's but no snapshot message:
	// it has no position and messageCount leaves it out.
	anchorOnly := map[string]bool{}
	for line := range bytes.Lines(src) {
		records := adapter.Feed(line)
		touched, err := folder.Apply(records)
		if err != nil {
			return expectation{}, fmt.Errorf("fold the transcript's records: %w", err)
		}
		for _, r := range records {
			switch {
			case r.Op == transcript.OpAnchor && !seen[r.ID]:
				anchorOnly[r.ID] = true
			case r.Op == transcript.OpMessage:
				delete(anchorOnly, r.ID)
			}
		}
		for _, id := range touched {
			if !seen[id] && !anchorOnly[id] {
				seen[id] = true
				e.order = append(e.order, id)
			}
		}
	}
	if !bytes.Equal(folder.Lines(), converted) {
		return expectation{}, errors.New("the fold of the adapter's records differs from transcript.Convert")
	}
	for _, id := range e.order {
		line, ok := folder.Line(id)
		if !ok {
			continue
		}
		decoded, err := transcript.Decode(append(line, '\n'))
		if err != nil || len(decoded) != 1 {
			return expectation{}, fmt.Errorf("decode the Convert line of %s: %w", id, err)
		}
		e.lines[id] = decoded[0]
	}
	return e, nil
}

// compareSnapshot lists how snap differs from want. Lines the server renders
// as nothing are printed with the reason.
func compareSnapshot(snap snapshot, want expectation, closed bool, out io.Writer) []string {
	var fails []string
	fail := func(format string, args ...any) { fails = append(fails, fmt.Sprintf(format, args...)) }

	byID := map[string]snapMessage{}
	for _, m := range snap.Messages {
		if _, dup := byID[m.ID]; dup {
			fail("duplicate message %s", m.ID)
		}
		byID[m.ID] = m
		if _, ok := want.lines[m.ID]; !ok {
			fail("message %s is not a line of the transcript's Convert", m.ID)
		}
	}
	for pos, id := range want.order {
		line, visible := want.lines[id]
		if !visible {
			continue
		}
		m, shown := byID[id]
		if !shown {
			why := hiddenReason(line)
			if why == "" {
				fail("Convert line %s (%s) is missing from the snapshot", id, line.Type)
			} else {
				fmt.Fprintf(out, "  not rendered by the server: %s (%s): %s\n", id, line.Type, why)
			}
			continue
		}
		// Positions are creation order, so equal positions are equal order.
		if m.Position != pos {
			fail("message %s at position %d, want %d", id, m.Position, pos)
		}
		for _, d := range compareMessage(m, line) {
			fail("message %s: %s", id, d)
		}
	}
	if snap.Session.MessageCount != len(want.order) {
		fail("session.messageCount %d, want %d", snap.Session.MessageCount, len(want.order))
	}
	if closed && (snap.Session.State != "closed" || snap.Session.CloseReason != "ended") {
		fail("session %s/%s, want closed/ended", snap.Session.State, snap.Session.CloseReason)
	}
	return fails
}

// hiddenReason says why the server renders a Convert line as nothing, or ""
// when it must render it. Only the reason seen on real transcripts is
// accepted; any other missing line fails the check, for a human to look at.
func hiddenReason(l transcript.Line) string {
	text := strings.TrimSpace(lineText(l))
	if text == "" && !slices.ContainsFunc(l.Blocks, func(b transcript.Block) bool { return b.Type == transcript.BlockToolUse }) {
		return "no text and no tool calls"
	}
	return ""
}

// lineText is the text of l's text blocks.
func lineText(l transcript.Line) string {
	var parts []string
	for _, b := range l.Blocks {
		if b.Type == transcript.BlockText {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n\n")
}

// compareMessage lists how a rendered message differs from its Convert line:
// role, text (whitespace-insensitive), and each tool call's id, name, input
// and result.
func compareMessage(m snapMessage, l transcript.Line) []string {
	var d []string
	if m.Role != l.Type {
		d = append(d, fmt.Sprintf("role %q, want %q", m.Role, l.Type))
	}
	if got, want := normText(m.Content), normText(lineText(l)); got != want {
		d = append(d, fmt.Sprintf("content %q, want %q", clip(got), clip(want)))
	}
	var tools []transcript.Block
	for _, b := range l.Blocks {
		if b.Type == transcript.BlockToolUse {
			tools = append(tools, b)
		}
	}
	if len(m.ToolCalls) != len(tools) {
		return append(d, fmt.Sprintf("%d tool calls, want %d", len(m.ToolCalls), len(tools)))
	}
	for i, b := range tools {
		tc := m.ToolCalls[i]
		if b.ID != "" && tc.ID != b.ID {
			d = append(d, fmt.Sprintf("tool call %d id %q, want %q", i, tc.ID, b.ID))
		}
		if tc.Name != b.Name {
			d = append(d, fmt.Sprintf("tool call %d name %q, want %q", i, tc.Name, b.Name))
		}
		if !sameJSON(tc.Input, b.Input) {
			d = append(d, fmt.Sprintf("tool call %d input %s, want %s", i, clip(string(tc.Input)), clip(string(b.Input))))
		}
		if diff := compareResult(tc, b.Result); diff != "" {
			d = append(d, fmt.Sprintf("tool call %d %s", i, diff))
		}
	}
	return d
}

// compareResult compares a rendered tool result with the line's: the server
// renders status success as type "text" and error as type "error".
func compareResult(tc snapTool, want *transcript.ToolResult) string {
	switch {
	case want == nil && tc.Result == nil:
		return ""
	case want == nil:
		return "has a result, want none"
	case tc.Result == nil:
		return "has no result"
	}
	wantType := "text"
	if want.Status == transcript.ToolStatusError {
		wantType = "error"
	}
	got := tc.Result.Output
	if got == "" {
		got = tc.Result.Error
	}
	if tc.Result.Type != wantType || normText(got) != normText(want.Output) {
		return fmt.Sprintf("result %s %q, want %s %q", tc.Result.Type, clip(got), wantType, clip(want.Output))
	}
	return ""
}

// normText drops whitespace differences and the IDE context tags the
// server's rendering strips.
func normText(s string) string {
	return strings.Join(strings.Fields(transcript.StripIDEContextTags(s)), " ")
}

// sameJSON compares two JSON values; an empty object equals none.
func sameJSON(a, b json.RawMessage) bool {
	decode := func(r json.RawMessage) any {
		var v any
		if len(r) == 0 || json.Unmarshal(r, &v) != nil {
			return nil
		}
		if m, ok := v.(map[string]any); ok && len(m) == 0 {
			return nil
		}
		return v
	}
	return reflect.DeepEqual(decode(a), decode(b))
}

func clip(s string) string {
	const n = 100
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

func compactJSON(b []byte) string {
	var out bytes.Buffer
	if json.Compact(&out, b) != nil {
		return string(b)
	}
	return out.String()
}

// fetchSnapshot joins session's viewer stream and returns its first frame,
// the snapshot.
func fetchSnapshot(ctx context.Context, creds *entireapi.Resolver, session string) ([]byte, error) {
	token, err := creds.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("get the token: %w", err)
	}
	apiURL, repoID, err := creds.Target(ctx)
	if err != nil {
		return nil, fmt.Errorf("get the repo target: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	u := apiURL + "/api/v0/repos/" + url.PathEscape(repoID) + "/stream/sessions/" + url.PathEscape(session) + "/events"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody) //nolint:gosec // the API URL the developer chose (--api or entire repo view)
	if err != nil {
		return nil, fmt.Errorf("build the request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "text/event-stream")
	// Never follow a redirect: the token goes only to the chosen API URL.
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := noRedirect.Do(req) //nolint:gosec // see the request above
	if err != nil {
		return nil, fmt.Errorf("join the viewer stream: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 512)) //nolint:errcheck // only for the message
		return nil, fmt.Errorf("join the viewer stream: %s: %s", res.Status, strings.TrimSpace(string(body)))
	}
	r := bufio.NewReaderSize(res.Body, 1<<20)
	event, data := "", []byte(nil)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("read the viewer stream before its snapshot: %w", err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: ") && event == "snapshot":
			data = append(data, strings.TrimPrefix(line, "data: ")...)
		case line == "" && event == "snapshot":
			return data, nil
		case line == "":
			event, data = "", nil
		}
	}
}
