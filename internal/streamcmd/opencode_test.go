package streamcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

const (
	openCode1Version = "1.18.33"
	openCode2Version = "2.2.6"
	runsNoSession    = "runs no session"
	notBoth          = "not both"
	// The sessions of the export fixtures (../opencode/testdata): v1_*.json
	// are OpenCode 1 exports of ses_test1, v2_*.json OpenCode 2 exports of
	// ses_test2.
	openCode1ID = "ses_test1"
	openCode2ID = "ses_test2"
)

// openCodeVersion is one OpenCode version the command is tested against,
// with its session's exports: first, then grown (a message replaced, new
// ones).
type openCodeVersion struct {
	version, id, first, grown string
}

var openCodeVersions = []openCodeVersion{
	{version: openCode1Version, id: openCode1ID, first: "v1_1.json", grown: "v1_3.json"},
	{version: openCode2Version, id: openCode2ID, first: "v2_1.json", grown: "v2_2.json"},
}

// openCodeTestdata is the opencode package's fixtures, found before any
// test changes the current folder.
var openCodeTestdata, _ = filepath.Abs(filepath.Join("..", "opencode", "testdata")) //nolint:errcheck // a failure shows as missing fixtures

func openCodeFixture(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join(openCodeTestdata, name)
}

// fakeOpenCode is a fake opencode of version: it answers --version, takes
// that version's list and export commands only (OpenCode 2's with
// --standalone), printing list.json and export-<id>.json of its folder, and
// otherwise, as the TUI, records its arguments and where it runs, then runs
// body with these functions:
//
//	list ID@DIR@UPDATED...  OpenCode's sessions are these
//	export_as ID FIXTURE    exporting ID prints the fixture
//	touch_db                OpenCode's database changed
//	wait_mark               wait for the ingest's mark (newEventIngest)
type fakeOpenCode struct {
	folder, argsFile, ranIn string
}

func newFakeOpenCode(t *testing.T, version, mark, body string) (fakeOpenCode, string) {
	t.Helper()
	base := t.TempDir()
	o := fakeOpenCode{folder: filepath.Join(base, "fake"), argsFile: filepath.Join(base, "args"), ranIn: filepath.Join(base, "pwd")}
	if err := os.MkdirAll(o.folder, 0o700); err != nil {
		t.Fatal(err)
	}
	fake := script(t, "opencode", `F='`+o.folder+`'
V='`+version+`'
FIX='`+filepath.Dir(openCodeFixture(t, "v1_1.json"))+`'
DB="$HOME/.local/share/opencode"
case "$V:$*" in
*:--version) echo "$V"; exit 0;;
1.*:"session list --format json") cat "$F/list.json" 2>/dev/null; exit 0;;
1.*:"export "*) exec cat "$F/export-$2.json";;
2.*:"session list --standalone --format json --max-count "*) cat "$F/list.json" 2>/dev/null || echo '[]'; exit 0;;
2.*:"session export --standalone "*) exec cat "$F/export-$4.json";;
1.*:"session "*|1.*:"export"|2.*:"session "*) echo "Error: unexpected $*" >&2; exit 2;;
esac
printf '%s\n' "$@" > '`+o.argsFile+`'
pwd -P > '`+o.ranIn+`'
list() {
	sep='['
	for e in "$@"; do
		id=${e%%@*}; rest=${e#*@}; dir=${rest%@*}; up=${rest##*@}
		printf '%s{"id":"%s","title":"t","updated":%s,"created":1,"projectId":"p","directory":"%s"}' "$sep" "$id" "$up" "$dir"
		sep=','
	done > "$F/list.json.tmp"
	echo ']' >> "$F/list.json.tmp"
	mv "$F/list.json.tmp" "$F/list.json"
}
export_as() { cp "$FIX/$2" "$F/export-$1.json.tmp"; mv "$F/export-$1.json.tmp" "$F/export-$1.json"; }
touch_db() { mkdir -p "$DB"; printf x >> "$DB/opencode.db-wal"; }
wait_mark() {
	n=0; while [ ! -e '`+mark+`' ]; do n=$((n+1)); [ $n -gt 400 ] && { echo "not streamed" >&2; exit 9; }; sleep 0.05; done
}
P=$(pwd -P)
`+body)
	// Run it once: macOS checks a new executable on its first run, which can
	// take longer on a busy machine than the command's 5 s version probe.
	if out, err := exec.CommandContext(t.Context(), fake, "--version").Output(); err != nil || strings.TrimSpace(string(out)) != version {
		t.Fatalf("the fake opencode: %q %v", out, err)
	}
	return o, fake
}

// list writes OpenCode's session list: id@dir@updated entries.
func (o fakeOpenCode) list(t *testing.T, entries ...string) {
	t.Helper()
	var items []string
	for _, e := range entries {
		parts := strings.Split(e, "@")
		items = append(items, `{"id":"`+parts[0]+`","title":"t","updated":`+parts[2]+`,"created":1,"projectId":"p","directory":"`+parts[1]+`"}`)
	}
	if err := os.WriteFile(filepath.Join(o.folder, "list.json"), []byte("["+strings.Join(items, ",")+"]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (o fakeOpenCode) exportAs(t *testing.T, id, fixture string) {
	t.Helper()
	data, err := os.ReadFile(openCodeFixture(t, fixture))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(o.folder, "export-"+id+".json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (o fakeOpenCode) args(t *testing.T) []string {
	t.Helper()
	return fakeRun{argsFile: o.argsFile}.agentArgs(t)
}

// streamedFold folds every record the ingest has of session id.
func streamedFold(t *testing.T, in *eventIngest, id string) []byte {
	t.Helper()
	in.mu.Lock()
	defer in.mu.Unlock()
	var records []transcript.Record
	for key, kinds := range in.kinds {
		if !strings.HasPrefix(key, id+"/") {
			continue
		}
		for i, kind := range kinds {
			if kind != kindRecords {
				continue
			}
			var body struct {
				Records []transcript.Record `json:"records"`
			}
			if err := json.Unmarshal(in.streams[key][i], &body); err != nil {
				t.Fatal(err)
			}
			records = append(records, body.Records...)
		}
	}
	got, err := transcript.Fold(records, transcript.Options{Agent: "opencode"})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func convertedFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(openCodeFixture(t, name))
	if err != nil {
		t.Fatal(err)
	}
	want, err := transcript.Convert(data, transcript.Options{Agent: "opencode"})
	if err != nil || len(want) == 0 {
		t.Fatalf("convert %s: %q %v", name, want, err)
	}
	return want
}

func (in *eventIngest) streamsOf(id string) [][]string {
	in.mu.Lock()
	defer in.mu.Unlock()
	var out [][]string
	for key, kinds := range in.kinds {
		if strings.HasPrefix(key, id+"/") {
			out = append(out, slices.Clone(kinds))
		}
	}
	return out
}

// A new session: opencode runs with its arguments as given, the session it
// creates in the launch folder is found, each export that changed is
// streamed (a message that grew is sent again and replaces the first, not
// duplicated), the last one when opencode exits, and the stream is closed.
// Its log holds the redacted messages.
func TestOpenCodeNewSessionStreams(t *testing.T) {
	for _, v := range openCodeVersions {
		t.Run(v.version, func(t *testing.T) {
			dir := checkout(t)
			mark := filepath.Join(t.TempDir(), "first-streamed")
			in, api := newEventIngest(t, mark, 3) // session.open and the first export's two messages
			o, fake := newFakeOpenCode(t, v.version, mark, `list "`+v.id+`@$P@5"
export_as `+v.id+` `+v.first+`
touch_db
wait_mark
export_as `+v.id+` `+v.grown+`
`)
			liveEnv(t, dir, fake, api, filepath.Join(t.TempDir(), "claude-home"))
			var term syncBuffer
			if err := Run(t.Context(), []string{openCodeBinName, "--", openCodePromptOption, "hi"}, strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got := o.args(t); !slices.Equal(got, []string{openCodePromptOption, "hi"}) {
				t.Errorf("opencode ran with %q", got)
			}
			streams := in.streamsOf(v.id)
			if len(streams) != 1 || streams[0][0] != kindOpen || streams[0][len(streams[0])-1] != kindClose {
				t.Fatalf("streams %v, want one, opened and closed\n%s", streams, statusLogs(t, dir))
			}
			if got, want := streamedFold(t, in, v.id), convertedFixture(t, v.grown); !bytes.Equal(got, want) {
				t.Fatalf("streamed records fold to\n%s\nwant (Convert of the last export)\n%s", got, want)
			}
			if _, err := os.Stat(filepath.Join(dir, ".entire", "tmp", "opencode", v.id+".redacted.jsonl")); err != nil {
				t.Errorf("no session log: %v", err)
			}
			if log := statusLogs(t, dir); !strings.Contains(log, "session "+v.id+": closed") || !strings.Contains(log, "opencode v"+v.version) {
				t.Errorf("status log:\n%s", log)
			}
		})
	}
}

// --session <id> runs opencode where the session ran, with the arguments as
// given; --continue resumes the newest session of the launch folder as
// --session <id>. Both stream it.
func TestOpenCodeResumeAndContinue(t *testing.T) {
	for _, v := range openCodeVersions {
		for _, args := range [][]string{{"-s", v.id}, {openCodeSessionOption + "=" + v.id}, {openCodeContinueOption}} {
			t.Run(v.version+" "+strings.Join(args, " "), func(t *testing.T) {
				dir := checkout(t)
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
				in, api := newIngest(t)
				o, fake := newFakeOpenCode(t, v.version, "", "touch_db\n")
				o.list(t, v.id+"@"+where+"@9", "ses_older@"+repo+"@5", "ses_elsewhere@/elsewhere@10")
				o.exportAs(t, v.id, v.first)
				liveEnv(t, dir, fake, api, filepath.Join(t.TempDir(), "claude-home"))
				var term syncBuffer
				if err := Run(t.Context(), append([]string{openCodeBinName, "--"}, args...), strings.NewReader(""), &term, &term); err != nil {
					t.Fatalf("err = %v\n%s", err, term.String())
				}
				want := args
				if args[0] == openCodeContinueOption {
					want = []string{openCodeSessionOption, v.id}
				}
				if got := o.args(t); !slices.Equal(got, want) {
					t.Errorf("opencode ran with %q, want %q", got, want)
				}
				if got, err := os.ReadFile(o.ranIn); err != nil || strings.TrimSpace(string(got)) != where {
					t.Errorf("opencode ran in %q (%v), want %s", got, err, where)
				}
				if got := in.stored(v.id); !slices.Equal(got, []string{kindOpen, kindRecords, kindRecords, kindClose}) {
					t.Errorf("stored %v\n%s", got, statusLogs(t, dir))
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
		{openCode1Version, []string{"some/project"}, "a project path"},
		{openCode2Version, []string{"--", "some/project"}, "a project path"},
		{openCode1Version, []string{"stats"}, "opencode subcommand"},
		{openCode2Version, []string{"mini"}, "opencode subcommand"},
		{openCode1Version, []string{"-h"}, runsNoSession},
		{openCode2Version, []string{"--completions", "zsh"}, runsNoSession},
		{openCode2Version, []string{"--server", "http://127.0.0.1:1"}, "another server"},
		{openCode1Version, []string{"-s", openCode1ID, "-c"}, notBoth},
		{openCode1Version, []string{openCodeForkOption}, "pass one of them too"},
		{openCode1Version, []string{"-cs", openCode1ID}, "on their own"},
		{openCode1Version, []string{"-s", "ses_unknown"}, "no such OpenCode session"},
		{openCode2Version, []string{"-s", "not-an-id"}, "not a valid OpenCode session ID"},
		{openCode1Version, []string{openCodeContinueOption}, "no OpenCode session to continue"},
		{openCode2Version, []string{"-s", "ses_elsewhere"}, "not in this checkout"},
	} {
		t.Run(tt.version+" "+strings.Join(tt.args, " "), func(t *testing.T) {
			dir := checkout(t)
			o, fake := newFakeOpenCode(t, tt.version, "", "")
			o.list(t, "ses_elsewhere@/elsewhere@1")
			liveEnv(t, dir, fake, "http://127.0.0.1:1", filepath.Join(t.TempDir(), "claude-home"))
			err := Run(t.Context(), append([]string{openCodeBinName, "--"}, tt.args...), strings.NewReader(""), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := o.args(t); got != nil {
				t.Errorf("opencode ran with %q", got)
			}
		})
	}
}

// OpenCode 1's --fork with --session is a new session (the fork), found
// after the launch; the session forked from is not streamed.
func TestOpenCodeForkIsANewSession(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	o, fake := newFakeOpenCode(t, openCode1Version, "", `list "ses_parent@$P@1" "`+openCode1ID+`@$P@2"
export_as `+openCode1ID+` v1_1.json
touch_db
`)
	o.list(t, "ses_parent@"+repo+"@1")
	o.exportAs(t, "ses_parent", "v1_3.json")
	liveEnv(t, dir, fake, api, filepath.Join(t.TempDir(), "claude-home"))
	var term syncBuffer
	if err := Run(t.Context(), []string{openCodeBinName, "--", "-s", "ses_parent", openCodeForkOption}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got := in.stored(openCode1ID); !slices.Equal(got, []string{kindOpen, kindRecords, kindRecords, kindClose}) {
		t.Errorf("the fork: stored %v\n%s", got, statusLogs(t, dir))
	}
	if got := in.stored("ses_parent"); got != nil {
		t.Errorf("the session forked from: stored %v", got)
	}
}

// opencode's exit code is the command's.
func TestOpenCodeExitCode(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	_, fake := newFakeOpenCode(t, openCode2Version, "", "exit 4\n")
	liveEnv(t, dir, fake, api, filepath.Join(t.TempDir(), "claude-home"))
	err := Run(t.Context(), []string{openCodeBinName}, strings.NewReader(""), io.Discard, io.Discard)
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != openCodeBinName {
		t.Fatalf("err = %v, want opencode's exit code 4", err)
	}
}

// list shows the checkout's OpenCode sessions as opencode:<id> (not those
// of other checkouts); attach streams one until Ctrl-C, leaving the stream
// open; a revert made while nothing streamed is a drop on the next attach,
// which sends nothing twice, and what was sent folds to Convert of the
// session's last export.
func TestAttachAndListOpenCode(t *testing.T) {
	for _, v := range []string{openCode1Version, openCode2Version} {
		t.Run(v, func(t *testing.T) {
			e := newAttachEnv(t)
			mark := filepath.Join(t.TempDir(), "unused")
			ingest, api := newEventIngest(t, mark, 1<<30)
			t.Setenv(apiEnv, api)
			o, fake := newFakeOpenCode(t, v, "", "")
			t.Setenv("PATH", filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
			sub := filepath.Join(e.repo, "sub")
			o.list(t, openCode1ID+"@"+sub+"@1700000000000", "ses_elsewhere@/elsewhere@1700000000001")
			o.exportAs(t, openCode1ID, "v1_3.json")

			var out, errout bytes.Buffer
			if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
				t.Fatalf("list: %v\n%s", err, errout.String())
			}
			lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
			if len(lines) != 1 || strings.Fields(lines[0])[0] != "opencode:"+openCode1ID || strings.Fields(lines[0])[1] != filepath.Base(sub) {
				t.Fatalf("list printed\n%s\nwant opencode:%s in sub\n%s", out.String(), openCode1ID, errout.String())
			}

			stop := e.attach(t, "opencode:"+openCode1ID)
			waitFor(t, "the session's messages", func() bool {
				return len(ingest.streamsOf(openCode1ID)) == 1 && len(ingest.streamsOf(openCode1ID)[0]) == 6
			})
			if stderr, err := stop(); err != nil {
				t.Fatalf("attach: %v\n%s", err, stderr)
			}
			o.exportAs(t, openCode1ID, "v1_4.json") // reverted while nothing streamed
			stop = e.attach(t, "opencode:"+openCode1ID)
			waitFor(t, "the drops", func() bool { return len(ingest.streamsOf(openCode1ID)[0]) == 8 }) // one per message
			if stderr, err := stop(); err != nil {
				t.Fatalf("attach: %v\n%s", err, stderr)
			}
			streams := ingest.streamsOf(openCode1ID)
			if len(streams) != 1 || slices.Contains(streams[0], kindClose) {
				t.Fatalf("streams %v, want one, left open", streams)
			}
			if got, want := streamedFold(t, ingest, openCode1ID), convertedFixture(t, "v1_4.json"); !bytes.Equal(got, want) {
				t.Fatalf("streamed records fold to\n%s\nwant\n%s", got, want)
			}
			if err := Run(t.Context(), e.args("attach", "opencode:ses_elsewhere"), strings.NewReader(""), io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "not in this checkout") {
				t.Errorf("attach of another checkout's session: %v", err)
			}
		})
	}
}
