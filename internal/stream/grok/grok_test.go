package grok

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A new session is given its ID, streamed from its first line and closed. A
// /rewind drops the turn it undoes, on the same stream.
func TestGrokNewSessionStreamsAndCloses(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingGrok(t, dir, api, `cat "$TURN" > updates.jsonl
sleep 0.7
echo '{"params":{"update":{"sessionUpdate":"rewind_marker","target_prompt_index":0}}}' >> updates.jsonl
cat "$TURN" >> updates.jsonl
`)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "-p", "hello"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	args := r.AgentArgs(t)
	if len(args) != 4 || args[0] != "--session-id" || !slices.Equal(args[2:], []string{"-p", "hello"}) {
		t.Fatalf("grok ran with %q", args)
	}
	got := in.Stored(args[1])
	if len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	events := bytes.Join(rawEvents(in, args[1]), nil)
	for want, n := range map[string]int{`"op":"drop"`: 3, `"agent":"Grok Build"`: 1, `"path":"a.txt"`: 1} {
		if c := bytes.Count(events, []byte(want)); c != n {
			t.Errorf("%s sent %d times, want %d", want, c, n)
		}
	}
	if ids := in.StreamIDs(args[1]); len(ids) != 1 {
		t.Errorf("streams %q, want one", ids)
	}
}

// Grok 2 rewrites a step's line until its tools finish: each step is sent
// once, whole, on one stream. Resuming a Grok 1 session follows the transcript
// Grok 2 continues it in.
func TestGrok2StreamsEachStepOnce(t *testing.T) {
	for _, resumed := range []bool{false, true} {
		t.Run(fmt.Sprintf("resumed=%v", resumed), func(t *testing.T) {
			dir := streamtest.Checkout(t)
			in, api := streamtest.NewIngest(t)
			r := streamtest.WritingGrok2(t, dir, api, `
user='{"role":"user","message":{"content":[{"type":"text","text":"hello"}]}}'
tool='{"type":"tool_use","name":"Shell","input":{"command":"sleep 1"}}'
put() { printf '%s\n' "$@" > new && mv new "$FILE"; }
put "$user"
put "$user" '{"role":"assistant","message":{"content":['"$tool"']}}'
sleep 0.7
step='{"role":"assistant","message":{"content":[{"type":"text","text":"on it"},'"$tool"']}}'
put "$user" "$step"
sleep 0.3
put "$user" "$step" '{"role":"assistant","message":{"content":[{"type":"text","text":"all done"}]}}'
`)
			args := []string{"--", "-p", "hello"}
			if resumed {
				repo, err := filepath.EvalSymlinks(dir)
				if err != nil {
					t.Fatal(err)
				}
				const id = "01a2c884-bc1e-7363-8f1f-3fa1dfee701c"
				streamtest.WriteGrokSession(t, r.Home, repo, id, "")
				args = []string{"--", "--resume", id}
			}
			var term streamtest.SyncBuffer
			if err := Run(t.Context(), append(r.Args, args...), strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			id := r.AgentArgs(t)[1]
			got := in.Stored(id)
			if len(got) != 5 || got[0] != streamtest.KindOpen || got[4] != streamtest.KindClose {
				t.Fatalf("stored %v, want the session opened, three messages and closed\n%s", got, term.String())
			}
			events := bytes.Join(rawEvents(in, id), nil)
			for _, want := range []string{`"hello"`, "on it", "sleep 1", "all done"} {
				if c := bytes.Count(events, []byte(want)); c != 1 {
					t.Errorf("%q sent %d times, want once", want, c)
				}
			}
			if ids := in.StreamIDs(id); len(ids) != 1 {
				t.Errorf("streams %q, want one", ids)
			}
		})
	}
}

func rawEvents(in *streamtest.Ingest, id string) [][]byte {
	var out [][]byte
	for _, e := range in.Events(id) {
		out = append(out, e)
	}
	return out
}

func TestChooseGrokSession(t *testing.T) {
	t.Parallel()
	const resumesID, attached = "resume ID", "separate arguments"
	for _, tt := range []struct{ args, run, session, err string }{
		{args: "-p hi", run: "--session-id NEW -p hi", session: "new NEW"},
		{args: "-s ID -p hi", run: "-s ID -p hi", session: "new ID"},
		{args: "-r ID", run: "-r ID", session: resumesID},
		{args: "--resume=ID hi", run: "--resume=ID hi", session: resumesID},
		{args: "-c -p hi", run: "--resume LAST -p hi"},
		{args: "--resume --trust", run: "--resume LAST --trust"},
		{args: "-p hi -- -r ID", run: "--session-id NEW -p hi -- -r ID", session: "new NEW"},
		{args: "-r ID -c", err: "only one of"},
		{args: "-r ID --fork-session", err: "--fork-session"},
		{args: "--cwd=/x", err: "--cwd"},
		{args: "-s", err: "needs a UUID"},
		{args: "-r=ID", run: "-r=ID", session: resumesID},
		{args: "-rID", err: attached},
		{args: "-sID", err: attached},
		{args: "-wtree", err: attached},
		{args: "-cp hi", err: attached},
	} {
		t.Run(tt.args, func(t *testing.T) {
			t.Parallel()
			session := ""
			got, err := chooseGrokSession(strings.Fields(tt.args), grokResolver{
				expect: func(id string) error { session = "new " + id; return nil },
				resume: func(id string) error { session = "resume " + id; return nil },
				latest: func() (string, error) { return "LAST", nil },
				newID:  func() (string, error) { return "NEW", nil },
			})
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("err = %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil || strings.Join(got, " ") != tt.run || session != tt.session {
				t.Errorf("runs %q on %q (err %v), want %q on %q", got, session, err, tt.run, tt.session)
			}
		})
	}
}

// Resuming runs grok in the folder the session ran in.
func TestGrokResumesWhereTheSessionRan(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingGrok(t, dir, api, `cat "$TURN" >> updates.jsonl`)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "01a2c884-bc1e-7363-8f1f-3fa1dfee701c"
	streamtest.WriteGrokSession(t, r.Home, repo, id, "")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "--resume", id), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if len(in.Stored(id)) == 0 {
		t.Errorf("not streamed\n%s", term.String())
	}
}
