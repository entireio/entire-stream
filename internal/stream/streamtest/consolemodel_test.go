//nolint:goconst // the tests' literal inputs and outputs, as written
package streamtest

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// The console wire fixtures (testdata/console_wire, copied byte for byte
// from entire-api: see SOURCE and README.md), replayed against the model:
// it answers each flow exactly as entire-api's real handlers do.

type wireFlow struct {
	Name    string     `json:"name"`
	Session string     `json:"session"`
	Steps   []wireStep `json:"steps"`
}

type wireStep struct {
	AdvanceS float64 `json:"advance_s"`
	As       string  `json:"as"`
	Request  *struct {
		Method string          `json:"method"`
		Path   string          `json:"path"`
		Body   json.RawMessage `json:"body"`
	} `json:"request"`
	Response *struct {
		Status int             `json:"status"`
		Body   json.RawMessage `json:"body"`
	} `json:"response"`
	// Stream opens the page's stream (GET path, SSE) and checks its first
	// frame, the snapshot, against Snapshot; then closes it.
	Stream *struct {
		Path string `json:"path"`
	} `json:"stream"`
	Snapshot json.RawMessage `json:"snapshot"`
}

func TestModelAnswersTheWireFixtures(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("testdata/console_wire/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("fixtures: %v %v", files, err)
	}
	for _, file := range files {
		t.Run(strings.TrimSuffix(filepath.Base(file), ".json"), func(t *testing.T) {
			t.Parallel()
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var flow wireFlow
			if err := json.Unmarshal(raw, &flow); err != nil {
				t.Fatalf("%s: %v", file, err)
			}
			replay(t, flow)
		})
	}
}

func replay(t *testing.T, flow wireFlow) {
	t.Helper()
	m, url := NewModel(t, "owner-token")
	m.SetToken("teammate-token", Teammate)
	m.SetToken("no-push-token", NoPush)
	tokens := map[string]string{"": "owner-token", Owner: "owner-token", Teammate: "teammate-token", NoPush: "no-push-token"}
	const session = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	if flow.Session != "absent" {
		m.OpenSession(session, Owner)
	}
	now := m.now
	vars := strings.NewReplacer("{{host_a}}", mintULID(t, now.Add(time.Hour)), "{{host_b}}", mintULID(t, now.Add(-time.Hour)),
		"{{host_c}}", mintULID(t, now))
	base := url + "/api/v0/repos/" + RepoGroupID + "/stream/sessions/" + session + "/"
	for i, step := range flow.Steps {
		m.Advance(time.Duration(step.AdvanceS * float64(time.Second)))
		token, ok := tokens[step.As]
		if step.Stream != nil {
			if !ok || step.Request != nil || len(step.Snapshot) == 0 {
				t.Fatalf("step %d: a stream step as %q needs a snapshot and no request", i, step.As)
			}
			got := firstFrame(t, base+vars.Replace(step.Stream.Path), token, "snapshot")
			var w, g any
			if err := json.Unmarshal([]byte(vars.Replace(string(step.Snapshot))), &w); err != nil {
				t.Fatalf("step %d: expected snapshot: %v", i, err)
			}
			if err := json.Unmarshal(got, &g); err != nil {
				t.Fatalf("step %d: snapshot %s: %v", i, got, err)
			}
			if err := matchWire("snapshot", w, g); err != nil {
				t.Fatalf("step %d stream %s: %v\n got %s", i, step.Stream.Path, err, got)
			}
			continue
		}
		if step.Request == nil {
			continue
		}
		if !ok || step.Response == nil {
			t.Fatalf("step %d: principal %q, response %v", i, step.As, step.Response)
		}
		path := base + vars.Replace(step.Request.Path)
		req, err := http.NewRequestWithContext(t.Context(), step.Request.Method, path, bytes.NewReader([]byte(vars.Replace(string(step.Request.Body)))))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(res.Body) //nolint:errcheck // compared below
		_ = res.Body.Close()
		want := step.Response
		if res.StatusCode != want.Status {
			t.Fatalf("step %d %s: status %d (%s), want %d", i, step.Request.Path, res.StatusCode, got, want.Status)
		}
		if res.StatusCode == http.StatusNoContent && len(got) != 0 {
			t.Fatalf("step %d: 204 with a body %s", i, got)
		}
		if ct := res.Header.Get("Content-Type"); res.StatusCode >= http.StatusBadRequest && ct != "application/problem+json" {
			t.Fatalf("step %d: a %d as %q, want application/problem+json", i, res.StatusCode, ct)
		}
		if len(want.Body) == 0 {
			continue
		}
		var w, g any
		if err := json.Unmarshal([]byte(vars.Replace(string(want.Body))), &w); err != nil {
			t.Fatalf("step %d: expected body: %v", i, err)
		}
		if err := json.Unmarshal(got, &g); err != nil {
			t.Fatalf("step %d: body %s: %v", i, got, err)
		}
		if err := matchWire("body", w, g); err != nil {
			t.Fatalf("step %d %s: %v\n got %s", i, step.Request.Path, err, got)
		}
	}
}

// firstFrame opens the SSE stream at url as token's principal, reads its
// first frame, which must be event, and returns its data.
func firstFrame(t *testing.T, url, token, event string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "text/event-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
		got, _ := io.ReadAll(res.Body) //nolint:errcheck // shown
		t.Fatalf("stream %s: %d %q %s", url, res.StatusCode, res.Header.Get("Content-Type"), got)
	}
	var name string
	var data []byte
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(nil, 8<<20)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "" && (name != "" || data != nil):
			if name != event {
				t.Fatalf("stream %s: first frame %q (%s), want %q", url, name, data, event)
			}
			return data
		case strings.HasPrefix(line, "event: "):
			name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = append(data, strings.TrimPrefix(line, "data: ")...)
		}
	}
	t.Fatalf("stream %s: ended before a frame (%v)", url, sc.Err())
	return nil
}

// matchWire compares a decoded answer with an expected one, with the
// fixtures' wildcards (README.md), as entire-api's replay does.
func matchWire(at string, want, got any) error {
	switch w := want.(type) {
	case string:
		switch w {
		case "{{any}}":
			return nil
		case "{{string}}":
			if _, ok := got.(string); ok {
				return nil
			}
			return fmt.Errorf("%s: %v is not a string", at, got)
		case "{{number}}":
			if _, ok := got.(float64); ok {
				return nil
			}
			return fmt.Errorf("%s: %v is not a number", at, got)
		case "{{timestamp}}":
			if s, ok := got.(string); ok {
				if _, err := time.Parse(time.RFC3339Nano, s); err == nil {
					return nil
				}
			}
			return fmt.Errorf("%s: %v is not an RFC 3339 time", at, got)
		}
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: %v is not an object", at, got)
		}
		if _, ok := g["$schema"]; ok {
			g = maps.Clone(g)
			delete(g, "$schema")
		}
		wk, gk := slices.Sorted(maps.Keys(w)), slices.Sorted(maps.Keys(g))
		if !slices.Equal(wk, gk) {
			return fmt.Errorf("%s: keys %v, want %v", at, gk, wk)
		}
		for _, k := range wk {
			if err := matchWire(at+"."+k, w[k], g[k]); err != nil {
				return err
			}
		}
		return nil
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return fmt.Errorf("%s: %v, want %d items", at, got, len(w))
		}
		for i := range w {
			if err := matchWire(fmt.Sprintf("%s[%d]", at, i), w[i], g[i]); err != nil {
				return err
			}
		}
		return nil
	}
	if !reflect.DeepEqual(want, got) {
		return fmt.Errorf("%s: %v, want %v", at, got, want)
	}
	return nil
}

// mintULID is a ULID with at's time, as a host on a clock at at mints its
// host_id.
func mintULID(t *testing.T, at time.Time) string {
	t.Helper()
	const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	var b [16]byte
	ms := uint64(at.UnixMilli())
	for i := range 6 {
		b[i] = byte(ms >> (40 - 8*i))
	}
	if _, err := rand.Read(b[6:]); err != nil {
		t.Fatal(err)
	}
	n := new(big.Int).SetBytes(b[:]) // 128 bits: 26 base-32 digits, the first at most 7
	out := make([]byte, 26)
	for i := 25; i >= 0; i-- {
		out[i] = alphabet[new(big.Int).And(n, big.NewInt(31)).Int64()]
		n.Rsh(n, 5)
	}
	return string(out)
}

// The wildcards and exact keys hold the model to the fixtures: a changed
// value is caught.
func TestMatchWireCatchesDrift(t *testing.T) {
	t.Parallel()
	want := map[string]any{"detail": "{{string}}", "code": "already_running", "machine": "mbp"}
	if err := matchWire("body", want, map[string]any{"detail": "x", "code": "already_running", "machine": "mini"}); err == nil {
		t.Fatal("a different machine matched")
	}
	if err := matchWire("body", want, map[string]any{"detail": "x", "code": "already_running"}); err == nil {
		t.Fatal("a missing key matched")
	}
	if err := matchWire("body", map[string]any{"web": false}, map[string]any{"$schema": "s", "web": false}); err != nil {
		t.Fatal(err)
	}
	if id := mintULID(t, time.Now()); len(id) != 26 || !ulidPattern.MatchString(id) {
		t.Fatalf("ulid %s", id)
	}
}

// session.cleared is refused, as entire-api refuses it: the console never
// posts it.
func TestModelRefusesSessionCleared(t *testing.T) {
	t.Parallel()
	replay(t, wireFlow{Steps: []wireStep{
		step(t, `{"request": {"method": "POST", "path": "host/register", "body": {"host_id": "{{host_a}}", "machine": "mbp"}},
			"response": {"status": 200, "body": {"host_id": "{{host_a}}", "web": false}}}`),
		step(t, `{"request": {"method": "POST", "path": "host/events", "body": {"host_id": "{{host_a}}", "events": [{"key": "c1", "kind": "session.cleared", "body": {"next_session_id": "7a2d3b9f-5c4e-4f6a-8b7c-2d3e4f5a6b7c"}}]}},
			"response": {"status": 400, "body": {"type": "https://entire.com/errors/invalid_event", "title": "Bad Request", "status": 400, "detail": "events[0]", "code": "invalid_event", "request_id": "{{string}}"}}}`),
	}})
}

func step(t *testing.T, s string) wireStep {
	t.Helper()
	var x wireStep
	if err := json.Unmarshal([]byte(s), &x); err != nil {
		t.Fatal(err)
	}
	return x
}
