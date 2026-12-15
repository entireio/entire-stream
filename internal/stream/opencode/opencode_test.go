package opencode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const (
	runsNoSession = "runs no session"
	notBoth       = "not both"
	kindEdited    = "files.edited"
)

// TestMain hides an installed opencode: no test may run the real OpenCode.
// Whole PATH directories holding an opencode are dropped (with whatever
// else they hold); tests put a fake first on PATH.
func TestMain(m *testing.M) {
	var keep []string
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		if _, err := os.Stat(filepath.Join(dir, openCodeBinName)); err != nil {
			keep = append(keep, dir)
		}
	}
	if err := os.Setenv("PATH", strings.Join(keep, string(os.PathListSeparator))); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

// openCodeVersion is one OpenCode version the command is tested against,
// with its session's exports: first, then grown (a message replaced, new
// ones).
type openCodeVersion struct {
	version, id, first, grown string
}

var openCodeVersions = []openCodeVersion{
	{version: streamtest.OpenCode1Version, id: streamtest.OpenCode1ID, first: "v1_1.json", grown: "v1_3.json"},
	{version: streamtest.OpenCode2Version, id: streamtest.OpenCode2ID, first: "v2_1.json", grown: "v2_2.json"},
}

// liveEnv is streamtest.LiveEnv in checkout dir with the fake opencode o
// first on PATH, OpenCode's data folder the fake's.
func liveEnv(t *testing.T, dir string, o streamtest.FakeOpenCode, api string) {
	t.Helper()
	data := os.Getenv("XDG_DATA_HOME")
	streamtest.LiveEnv(t, dir, o.Bin, api, filepath.Join(t.TempDir(), "home"))
	t.Setenv("XDG_DATA_HOME", data)
}

// streamedFold folds every record the ingest stored of session id.
func streamedFold(t *testing.T, in *streamtest.Ingest, id string) []byte {
	t.Helper()
	var records []transcript.Record
	kinds := in.Stored(id)
	for i, body := range in.Events(id) {
		if kinds[i] != streamtest.KindRecords {
			continue
		}
		var b struct {
			Records []transcript.Record `json:"records"`
		}
		if err := json.Unmarshal(body, &b); err != nil {
			t.Fatal(err)
		}
		records = append(records, b.Records...)
	}
	got, err := transcript.Fold(records, transcript.Options{Agent: "opencode"})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func convertedFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(streamtest.OpenCodeFixture(t, name))
	if err != nil {
		t.Fatal(err)
	}
	want, err := transcript.Convert(data, transcript.Options{Agent: "opencode"})
	if err != nil || len(want) == 0 {
		t.Fatalf("convert %s: %q %v", name, want, err)
	}
	return want
}

// A new session: opencode runs with its arguments as given, the session it
// creates in the launch folder is found, each export that changed is
// streamed (a message that grew is sent again and replaces the first, not
// duplicated), the last one when opencode exits, and the stream is closed.
// Its log holds the redacted messages.
func TestOpenCodeNewSessionStreams(t *testing.T) {
	for _, v := range openCodeVersions {
		t.Run(v.version, func(t *testing.T) {
			dir := streamtest.Checkout(t)
			in, api := streamtest.NewIngest(t)
			o := streamtest.NewFakeOpenCode(t, v.version, `list "`+v.id+`@$P@5"
export_as `+v.id+` `+v.first+`
touch_db
wait_log `+v.id+` 2
export_as `+v.id+` `+v.grown+`
`)
			liveEnv(t, dir, o, api)
			var term streamtest.SyncBuffer
			if err := Run(t.Context(), []string{"--", openCodePromptOption, "hi"}, strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got := o.AgentArgs(t); !slices.Equal(got, []string{openCodePromptOption, "hi"}) {
				t.Errorf("opencode ran with %q", got)
			}
			got := in.Stored(v.id)
			if len(in.StreamIDs(v.id)) != 1 || len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose {
				t.Fatalf("stored %v on %d streams, want one, opened and closed\n%s", got, len(in.StreamIDs(v.id)), streamtest.StatusLogs(t, dir))
			}
			if got, want := streamedFold(t, in, v.id), convertedFixture(t, v.grown); !bytes.Equal(got, want) {
				t.Fatalf("streamed records fold to\n%s\nwant (Convert of the last export)\n%s", got, want)
			}
			if _, err := os.Stat(filepath.Join(dir, ".entire", "tmp", "opencode", v.id+".redacted.jsonl")); err != nil {
				t.Errorf("no session log: %v", err)
			}
			if log := streamtest.StatusLogs(t, dir); !strings.Contains(log, "session "+v.id+": closed") || !strings.Contains(log, "opencode v"+v.version+":") {
				t.Errorf("status log:\n%s", log)
			}
		})
	}
}

// OpenCode's database moved (OPENCODE_DB, absolute or relative to its data
// folder, as a release channel's own file is named too): the stream
// watches the file opencode says it uses, so the session streams while
// opencode runs (wait_log waits for a live export), not only at its exit.
func TestOpenCodeStreamsLiveFromAMovedDatabase(t *testing.T) {
	for _, v := range openCodeVersions {
		for _, db := range []string{"opencode-dev.db", "abs"} {
			t.Run(v.version+" "+db, func(t *testing.T) {
				dir := streamtest.Checkout(t)
				in, api := streamtest.NewIngest(t)
				o := streamtest.NewFakeOpenCode(t, v.version, `list "`+v.id+`@$P@5"
export_as `+v.id+` `+v.first+`
touch_db
wait_log `+v.id+` 2
export_as `+v.id+` `+v.grown+`
`)
				liveEnv(t, dir, o, api)
				if db == "abs" {
					db = filepath.Join(t.TempDir(), "elsewhere", "sessions.db")
				}
				t.Setenv("OPENCODE_DB", db)
				o.TouchDB(t) // OpenCode ran before
				var term streamtest.SyncBuffer
				if err := Run(t.Context(), []string{"--", openCodePromptOption, "hi"}, strings.NewReader(""), &term, &term); err != nil {
					t.Fatalf("err = %v\n%s", err, term.String())
				}
				if got, want := streamedFold(t, in, v.id), convertedFixture(t, v.grown); !bytes.Equal(got, want) {
					t.Fatalf("streamed records fold to\n%s\nwant\n%s", got, want)
				}
				if strings.Contains(term.String(), "isn't there") {
					t.Errorf("warned of a missing database:\n%s", term.String())
				}
			})
		}
	}
}

// When the database opencode names isn't there (OpenCode never ran, or
// keeps its sessions elsewhere), the command says so before OpenCode
// starts: live updates may not come.
func TestOpenCodeWarnsOfAMissingDatabase(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode2Version, "")
	liveEnv(t, dir, o, api)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), nil, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	want := "warning: OpenCode's database " + filepath.Join(os.Getenv("XDG_DATA_HOME"), "opencode", "opencode.db") + " isn't there yet"
	if got := term.String(); strings.Count(got, want) != 1 {
		t.Fatalf("the terminal shows\n%s\nwant one %q", got, want)
	}
}

// opencode's output files go to the checkout's .entire/tmp/opencode, so
// git ignores that folder before opencode's first command, not only once
// the stream starts.
func TestOpenCodeKeepsItsOutputOutOfGit(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode2Version, "")
	liveEnv(t, dir, o, api)
	if err := Run(t.Context(), nil, strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	got := o.Ignored(t)
	if len(got) == 0 {
		t.Fatal("opencode never ran")
	}
	for i, g := range got {
		if g != "ignored" {
			t.Fatalf("opencode's run %d of %d: .entire/tmp/opencode %s by git (all: %q)", i+1, len(got), g, got)
		}
	}
}

// editsExport is an OpenCode 1 export of session id that ran in dir, its
// assistant's tool calls in state status: an edit and a write by absolute
// path, an apply_patch adding a file by a path relative to dir and moving
// another, a write that failed, and an edit outside the checkout repo.
func editsExport(t *testing.T, id, dir, repo, status string) []byte {
	t.Helper()
	tool := func(call, name, input, st string) string {
		return `{"id":"prt_` + call + `","type":"tool","callID":"` + call + `","tool":"` + name + `","state":{"status":"` + st + `","input":` + input + `,"output":""}}`
	}
	patch, err := json.Marshal(map[string]string{
		"patchText": "*** Begin Patch\n*** Add File: new.txt\n+x\n*** Update File: old.txt\n*** Move to: moved.txt\n@@\n-a\n+b\n*** End Patch",
	})
	if err != nil {
		t.Fatal(err)
	}
	parts := []string{
		tool("call_e", "edit", `{"filePath":"`+filepath.Join(repo, "a.go")+`","oldString":"x","newString":"y"}`, status),
		tool("call_w", "write", `{"filePath":"`+filepath.Join(repo, "b.go")+`","content":"z"}`, status),
		tool("call_p", "apply_patch", string(patch), status),
		tool("call_f", "write", `{"filePath":"`+filepath.Join(repo, "failed.go")+`","content":"z"}`, "error"),
		tool("call_o", "edit", `{"filePath":"/elsewhere/c.go","oldString":"x","newString":"y"}`, status),
	}
	return []byte(`{"info":{"id":"` + id + `","directory":"` + dir + `","title":"t"},"messages":[
 {"info":{"id":"msg_u1","sessionID":"` + id + `","role":"user","time":{"created":1700000000000}},"parts":[{"id":"prt_u1","type":"text","text":"Edit."}]},
 {"info":{"id":"msg_a1","sessionID":"` + id + `","role":"assistant","time":{"created":1700000001000}},"parts":[` + strings.Join(parts, ",") + `]}
]}`)
}

// OpenCode's edit, write and apply_patch calls that completed are sent as
// files.edited, relative to the checkout (a patch's relative paths from
// the folder the session ran in, a subfolder here), once, when they
// complete: not while they run, not when they failed, not outside the
// checkout.
func TestOpenCodeSendsItsEdits(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	id := streamtest.OpenCode1ID
	in, api := streamtest.NewIngest(t)
	completed := filepath.Join(t.TempDir(), "completed.json")
	if err := os.WriteFile(completed, editsExport(t, id, sub, repo, "completed"), 0o600); err != nil {
		t.Fatal(err)
	}
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, `touch_db
wait_log `+id+` 2
cp '`+completed+`' "$F/export-`+id+`.json"
`)
	o.List(t, id+"@"+sub+"@5")
	o.ExportData(t, id, editsExport(t, id, sub, repo, "running"))
	liveEnv(t, dir, o, api)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), []string{"--", "-s", id}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	kinds, events := in.Stored(id), in.Events(id)
	var edited []string
	sent := 0
	for i, kind := range kinds {
		if kind != kindEdited {
			continue
		}
		sent++
		var body struct {
			Paths []struct {
				Path string `json:"path"`
			} `json:"paths"`
		}
		if err := json.Unmarshal(events[i], &body); err != nil {
			t.Fatal(err)
		}
		for _, p := range body.Paths {
			edited = append(edited, p.Path)
		}
	}
	if want := []string{"a.go", "b.go", "sub/new.txt", "sub/old.txt", "sub/moved.txt"}; sent != 1 || !slices.Equal(edited, want) {
		t.Fatalf("files.edited sent %q in %d events, want %q in one\nstored %v\n%s", edited, sent, want, kinds, streamtest.StatusLogs(t, dir))
	}
}

// A subagent streams through the command. Its stream opens with the root
// as parent and sends its own edit. The root's stream sends
// subagent.spawned naming it once its call completes. Both close, and the
// closing line counts the subagent.
func TestOpenCodeStreamsASubagent(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	root, child := streamtest.OpenCode1ID, "ses_child1"
	childStream := root + ":agent:" + child
	in, api := streamtest.NewIngest(t)
	task := func(status string) string {
		return `{"id":"prt_t1","type":"tool","callID":"call_t1","tool":"task","state":{"status":"` + status +
			`","input":{"subagent_type":"general","description":"child work","prompt":"go"},"output":"done","metadata":{"sessionId":"` + child + `"}}}`
	}
	rootExport := func(status string) []byte {
		return []byte(`{"info":{"id":"` + root + `","directory":"` + repo + `","title":"t"},"messages":[
 {"info":{"id":"msg_u1","sessionID":"` + root + `","role":"user","time":{"created":1700000000000}},"parts":[{"id":"prt_u1","type":"text","text":"go"}]},
 {"info":{"id":"msg_a1","sessionID":"` + root + `","role":"assistant","time":{"created":1700000001000}},"parts":[` + task(status) + `]}]}`)
	}
	childExport := []byte(`{"info":{"id":"` + child + `","parentID":"` + root + `","directory":"` + repo + `","title":"c"},"messages":[
 {"info":{"id":"msg_u1","sessionID":"` + child + `","role":"user","time":{"created":1700000000000}},"parts":[{"id":"prt_u1","type":"text","text":"go"}]},
 {"info":{"id":"msg_a1","sessionID":"` + child + `","role":"assistant","time":{"created":1700000001000,"completed":1700000002000}},"parts":[
  {"id":"prt_w","type":"tool","callID":"call_w","tool":"write","state":{"status":"completed","input":{"filePath":"` + filepath.Join(repo, "child.txt") + `","content":"x"},"output":""}}]}]}`)
	completed := filepath.Join(t.TempDir(), "completed.json")
	if err := os.WriteFile(completed, rootExport("completed"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The completed root export replaces the running one atomically (a
	// poll may read it meanwhile), as export_as does.
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, `touch_db
wait_log `+root+`.subagents/`+child+` 2
cp '`+completed+`' "$F/export-`+root+`.json.tmp" && mv "$F/export-`+root+`.json.tmp" "$F/export-`+root+`.json"
touch_db
wait_log `+root+` 3
`)
	o.List(t, root+"@"+repo+"@5")
	o.ExportData(t, root, rootExport("running"))
	o.ExportData(t, child, childExport)
	liveEnv(t, dir, o, api)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), []string{"--", "-s", root}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	kinds := in.Stored(childStream)
	if len(kinds) == 0 || kinds[0] != streamtest.KindOpen || kinds[len(kinds)-1] != streamtest.KindClose {
		t.Fatalf("subagent stored %v, want opened and closed\n%s", kinds, streamtest.StatusLogs(t, dir))
	}
	var open struct {
		ParentSessionID string `json:"parentSessionId"`
	}
	if err := json.Unmarshal(in.Events(childStream)[0], &open); err != nil || open.ParentSessionID != root {
		t.Errorf("subagent's session.open parent = %q, %v", open.ParentSessionID, err)
	}
	count := func(kinds []string, kind string) int {
		n := 0
		for _, k := range kinds {
			if k == kind {
				n++
			}
		}
		return n
	}
	if n := count(kinds, kindEdited); n != 1 {
		t.Errorf("the subagent's stream has %d files.edited, want its one edit: %v", n, kinds)
	}
	if n := count(in.Stored(root), kindEdited); n != 0 {
		t.Errorf("the root's stream has %d files.edited, want none (the edit is the subagent's): %v", n, in.Stored(root))
	}
	spawned := false
	for i, kind := range in.Stored(root) {
		if kind == "subagent.spawned" && strings.Contains(string(in.Events(root)[i]), childStream) {
			spawned = true
		}
	}
	if !spawned {
		t.Errorf("the root sent no subagent.spawned naming %s: %v", childStream, in.Stored(root))
	}
	if !strings.Contains(term.String(), "(including 1 subagent's)") {
		t.Errorf("the closing line doesn't count the subagent:\n%s", term.String())
	}
}

// --session <id> runs opencode where the session ran, with the arguments as
// given; --continue resumes the newest session of the launch folder as
// --session <id>. Both stream it.
func TestOpenCodeResumeAndContinue(t *testing.T) {
	for _, v := range openCodeVersions {
		for _, args := range [][]string{{"-s", v.id}, {openCodeSessionOption + "=" + v.id}, {openCodeContinueOption}} {
			t.Run(v.version+" "+strings.Join(args, " "), func(t *testing.T) {
				dir := streamtest.Checkout(t)
				repo, err := filepath.EvalSymlinks(dir)
				if err != nil {
					t.Fatal(err)
				}
				where := repo
				if args[0] != openCodeContinueOption {
					where = filepath.Join(repo, "sub")
					if err := os.MkdirAll(where, 0o700); err != nil {
						t.Fatal(err)
					}
				}
				in, api := streamtest.NewIngest(t)
				o := streamtest.NewFakeOpenCode(t, v.version, "touch_db\n")
				o.List(t, v.id+"@"+where+"@9", "ses_older@"+repo+"@5", "ses_elsewhere@/elsewhere@10")
				o.ExportAs(t, v.id, v.first)
				liveEnv(t, dir, o, api)
				var term streamtest.SyncBuffer
				if err := Run(t.Context(), append([]string{"--"}, args...), strings.NewReader(""), &term, &term); err != nil {
					t.Fatalf("err = %v\n%s", err, term.String())
				}
				want := args
				if args[0] == openCodeContinueOption {
					want = []string{openCodeSessionOption, v.id}
				}
				if got := o.AgentArgs(t); !slices.Equal(got, want) {
					t.Errorf("opencode ran with %q, want %q", got, want)
				}
				if got, err := os.ReadFile(o.RanIn); err != nil || strings.TrimSpace(string(got)) != where {
					t.Errorf("opencode ran in %q (%v), want %s", got, err, where)
				}
				if got := in.Stored(v.id); !slices.Equal(got, []string{streamtest.KindOpen, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindClose}) {
					t.Errorf("stored %v\n%s", got, streamtest.StatusLogs(t, dir))
				}
			})
		}
	}
}

// What entire stream opencode can't stream is refused before opencode runs.
func TestOpenCodeRefusals(t *testing.T) {
	for _, tt := range []struct {
		version string
		args    []string
		want    string
	}{
		{streamtest.OpenCode1Version, []string{"some/project"}, "a project path"},
		{streamtest.OpenCode2Version, []string{"--", "some/project"}, "a project path"},
		{streamtest.OpenCode1Version, []string{"stats"}, "opencode subcommand"},
		{streamtest.OpenCode2Version, []string{"mini"}, "opencode subcommand"},
		{streamtest.OpenCode1Version, []string{"-h"}, runsNoSession},
		{streamtest.OpenCode2Version, []string{"--completions", "zsh"}, runsNoSession},
		{streamtest.OpenCode2Version, []string{"--server", "http://127.0.0.1:1"}, "another server"},
		{streamtest.OpenCode1Version, []string{"-s", streamtest.OpenCode1ID, "-c"}, notBoth},
		{streamtest.OpenCode1Version, []string{openCodeForkOption}, "pass one of them too"},
		{streamtest.OpenCode1Version, []string{"-cs", streamtest.OpenCode1ID}, "on their own"},
		{streamtest.OpenCode1Version, []string{"-s", "ses_unknown"}, "no such OpenCode session"},
		{streamtest.OpenCode2Version, []string{"-s", "not-an-id"}, "not a valid OpenCode session ID"},
		{streamtest.OpenCode1Version, []string{openCodeContinueOption}, "no OpenCode session to continue"},
		{streamtest.OpenCode2Version, []string{"-s", "ses_elsewhere"}, "not in this checkout"},
	} {
		t.Run(tt.version+" "+strings.Join(tt.args, " "), func(t *testing.T) {
			dir := streamtest.Checkout(t)
			o := streamtest.NewFakeOpenCode(t, tt.version, "")
			o.List(t, "ses_elsewhere@/elsewhere@1")
			liveEnv(t, dir, o, "http://127.0.0.1:1")
			err := Run(t.Context(), append([]string{"--"}, tt.args...), strings.NewReader(""), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := o.AgentArgs(t); got != nil {
				t.Errorf("opencode ran with %q", got)
			}
		})
	}
}

// OpenCode 1's --fork with --session is a new session (the fork), found
// after the launch; the session forked from is not streamed.
func TestOpenCodeForkIsANewSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, `list "ses_parent@$P@1" "`+streamtest.OpenCode1ID+`@$P@2"
export_as `+streamtest.OpenCode1ID+` v1_1.json
touch_db
`)
	o.List(t, "ses_parent@"+repo+"@1")
	o.ExportAs(t, "ses_parent", "v1_3.json")
	liveEnv(t, dir, o, api)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), []string{"--", "-s", "ses_parent", openCodeForkOption}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got := in.Stored(streamtest.OpenCode1ID); !slices.Equal(got, []string{streamtest.KindOpen, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindClose}) {
		t.Errorf("the fork: stored %v\n%s", got, streamtest.StatusLogs(t, dir))
	}
	if got := in.Stored("ses_parent"); got != nil {
		t.Errorf("the session forked from: stored %v", got)
	}
}

// opencode's exit code is the command's.
func TestOpenCodeExitCode(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode2Version, "exit 4\n")
	liveEnv(t, dir, o, api)
	err := Run(t.Context(), nil, strings.NewReader(""), io.Discard, io.Discard)
	var exit *agentrun.ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != openCodeBinName {
		t.Fatalf("err = %v, want opencode's exit code 4", err)
	}
}

// A session's run whose streaming stopped while opencode still ran (the
// stream left open), its log then cut short (a partial last line, as a process killed mid-write leaves), is
// resumed by the next run on the same stream: the server stores each
// event once (one not yet acknowledged may be sent again), nothing is lost, the partial line is no event, and the
// records fold to the session's last export.
func TestOpenCodeResumesAStoppedStream(t *testing.T) {
	for _, v := range openCodeVersions {
		t.Run(v.version, func(t *testing.T) {
			dir := streamtest.Checkout(t)
			repo, err := filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			in, api := streamtest.NewIngest(t)
			quit := filepath.Join(t.TempDir(), "quit")
			o := streamtest.NewFakeOpenCode(t, v.version, "touch_db\nwhile [ ! -f '"+quit+"' ]; do sleep 0.05; done\n")
			o.List(t, v.id+"@"+repo+"@5")
			o.ExportAs(t, v.id, v.first)
			liveEnv(t, dir, o, api)

			ctx, cancel := context.WithCancel(t.Context())
			var term streamtest.SyncBuffer
			done := make(chan error, 1)
			go func() { done <- Run(ctx, []string{"--", "-s", v.id}, strings.NewReader(""), &term, &term) }()
			streamtest.WaitFor(t, "the session's records", func() bool {
				return slices.Contains(in.Stored(v.id), streamtest.KindRecords)
			})
			cancel() // streaming stops; opencode goes on until told to quit
			// The follow ends at once on the cancel; opencode quitting
			// before it did would close the stream.
			time.Sleep(500 * time.Millisecond)
			if err := os.WriteFile(quit, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil { // the summary reports the stream left open
				t.Logf("the stopped run: %v", err)
			}
			first := in.Stored(v.id)
			if slices.Contains(first, streamtest.KindClose) {
				t.Fatalf("a stopped run closed the session: %v", first)
			}
			log := filepath.Join(dir, ".entire", "tmp", "opencode", v.id+".redacted.jsonl")
			f, err := os.OpenFile(log, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString(`{"info":{"id":"msg_cut`); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()

			o.ExportAs(t, v.id, v.grown)
			term = streamtest.SyncBuffer{}
			if err := Run(t.Context(), []string{"--", "-s", v.id}, strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			got := in.Stored(v.id)
			if streams := in.StreamIDs(v.id); len(streams) != 1 {
				t.Fatalf("%d streams, want the stopped one resumed\n%s", len(streams), streamtest.StatusLogs(t, dir))
			}
			if !slices.Equal(got[:len(first)], first) || got[len(got)-1] != streamtest.KindClose {
				t.Fatalf("stored %v after %v, want it continued and closed", got, first)
			}
			seqs := map[int]int{}
			for _, body := range in.Received() {
				var req struct {
					Events []struct {
						Seq int `json:"seq"`
					} `json:"events"`
				}
				if err := json.Unmarshal(body, &req); err != nil {
					t.Fatal(err)
				}
				for _, e := range req.Events {
					seqs[e.Seq]++
				}
			}
			// Events the server hadn't acknowledged when the stream stopped may
			// be sent again (the protocol allows it, and state is saved only
			// now and then): what matters is that the server stored each
			// event once, in order, and that every event sent was stored.
			for seq := range seqs {
				if seq < 1 || seq > len(got) {
					t.Errorf("event %d was sent but never stored (stored %d)", seq, len(got))
				}
			}
			for seq := 1; seq <= len(got); seq++ {
				if seqs[seq] == 0 {
					t.Errorf("event %d was stored but never sent", seq)
				}
			}
			if got, want := streamedFold(t, in, v.id), convertedFixture(t, v.grown); !bytes.Equal(got, want) {
				t.Fatalf("streamed records fold to\n%s\nwant (Convert of the last export)\n%s", got, want)
			}
		})
	}
}
