package streamtest

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// OpenCode versions the fake opencode answers as, one of each major.
const (
	OpenCode1Version = "1.18.33"
	OpenCode2Version = "2.2.6"
)

// The sessions of the OpenCode export fixtures (OpenCodeFixture): v1_*.json
// are OpenCode 1 exports of OpenCode1ID, v2_*.json OpenCode 2 exports of
// OpenCode2ID.
const (
	OpenCode1ID = "ses_test1"
	OpenCode2ID = "ses_test2"
)

// xdgDataHomeEnv holds OpenCode's data folder (opencode/ inside it).
const xdgDataHomeEnv = "XDG_DATA_HOME"

// openCodeDBEnv moves OpenCode's database file (relative: in its data
// folder).
const openCodeDBEnv = "OPENCODE_DB"

// OpenCodeFixture is the path of an OpenCode export fixture of the
// internal/opencode package's testdata.
func OpenCodeFixture(t *testing.T, name string) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot find the OpenCode fixtures")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "opencode", "testdata", name)
}

// FakeOpenCode is a fake opencode (NewFakeOpenCode) and the files it keeps.
type FakeOpenCode struct {
	FakeRun // its arguments as the TUI (AgentArgs)

	Bin     string // the fake, to put first on PATH
	RanIn   string // the folder it ran in as the TUI (pwd -P), once it ran
	folder  string // its session list and exports
	ignored string // per run but --version: whether git ignored .entire/tmp/opencode
}

// NewFakeOpenCode is a fake opencode of version: it answers --version and
// prints its database file (honouring OPENCODE_DB),
// takes that version's list and export commands only (OpenCode 2's with
// --standalone), printing the list (List) and the exports (ExportAs) of its
// folder, and otherwise, as the TUI, records its arguments and where it
// runs, then runs body with P the folder it runs in and these functions:
//
//	list ID@DIR@UPDATED...  OpenCode's sessions are these
//	export_as ID FIXTURE    exporting ID prints the fixture
//	touch_db                OpenCode's database changed
//	                        (OPENCODE_DB's, as opencode db path prints it)
//	wait_log ID N           wait until the stream logged N lines of ID
//
// To a pipe it prints the list and an export as the real opencode may: their
// first 64 KiB only (the pipe's buffer), exiting 0. OpenCode's data folder
// is moved into a test folder (XDG_DATA_HOME), never the developer's own.
func NewFakeOpenCode(t *testing.T, version, body string) FakeOpenCode {
	t.Helper()
	base := t.TempDir()
	o := FakeOpenCode{folder: filepath.Join(base, "fake"), RanIn: filepath.Join(base, "pwd"), ignored: filepath.Join(base, "ignored")}
	o.Command, o.ArgsFile = "opencode", filepath.Join(base, "args")
	if err := os.MkdirAll(o.folder, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv(xdgDataHomeEnv, filepath.Join(base, "data-home"))
	t.Setenv(openCodeDBEnv, "") // OpenCode's own database file, unless a test moves it
	o.Bin = Script(t, "opencode", `F='`+o.folder+`'
V='`+version+`'
FIX='`+filepath.Dir(OpenCodeFixture(t, "v1_1.json"))+`'
DB="$XDG_DATA_HOME/opencode"
out() { if [ -f "$F/slow" ]; then sleep "$(cat "$F/slow")"; fi; if [ -p /dev/stdout ]; then head -c 65536 "$1"; else cat "$1"; fi; }
if [ "$*" != --version ]; then
	if git check-ignore -q .entire/tmp/opencode/probe 2>/dev/null; then echo ignored; else echo "not ignored"; fi >> '`+o.ignored+`'
fi
db_file() { case "${OPENCODE_DB:-}" in "") echo "$DB/opencode.db";; /*|:memory:) echo "$OPENCODE_DB";; *) echo "$DB/$OPENCODE_DB";; esac; }
case "$V:$*" in
*:--version) echo "$V"; exit 0;;
1.*:"db path"|2.*:"debug paths db") db_file; exit 0;;
1.*:"session list --format json") out "$F/list.json" 2>/dev/null; exit 0;;
1.*:"export "*) out "$F/export-$2.json"; exit;;
2.*:"session list --standalone --format json --max-count "*) out "$F/list.json" 2>/dev/null || echo '[]'; exit 0;;
2.*:"session export --standalone "*) out "$F/export-$4.json"; exit;;
1.*:"session "*|1.*:"export"|2.*:"session "*) echo "Error: unexpected $*" >&2; exit 2;;
esac
printf '%s\n' "$@" > '`+o.ArgsFile+`'
pwd -P > '`+o.RanIn+`'
P=$(pwd -P)
ROOT=$(git rev-parse --show-toplevel)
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
touch_db() { f=$(db_file); mkdir -p "$(dirname "$f")"; : >> "$f"; printf x >> "$f-wal"; }
wait_log() {
	n=0
	while [ "$(cat "$ROOT/.entire/tmp/opencode/$1.redacted.jsonl" 2>/dev/null | wc -l)" -lt "$2" ]; do
		n=$((n+1)); [ $n -gt 400 ] && { echo "not logged" >&2; exit 9; }; sleep 0.05
	done
}
`+body)
	// Run it once: macOS checks a new executable on its first run, which can
	// take longer on a busy machine than the command's 5 s version probe.
	if out, err := exec.CommandContext(t.Context(), o.Bin, "--version").Output(); err != nil || strings.TrimSpace(string(out)) != version {
		t.Fatalf("the fake opencode: %q %v", out, err)
	}
	return o
}

// Ignored is, for each run of the fake but --version, in order, whether
// git ignored the checkout's .entire/tmp/opencode then ("ignored" or "not
// ignored"): opencode's output files go there.
func (o FakeOpenCode) Ignored(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(o.ignored)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// List writes OpenCode's session list: id@dir@updated entries.
func (o FakeOpenCode) List(t *testing.T, entries ...string) {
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

// ExportAs makes exporting session id print fixture (OpenCodeFixture).
func (o FakeOpenCode) ExportAs(t *testing.T, id, fixture string) {
	t.Helper()
	data, err := os.ReadFile(OpenCodeFixture(t, fixture))
	if err != nil {
		t.Fatal(err)
	}
	o.ExportData(t, id, data)
}

// ExportData makes exporting session id print data.
func (o FakeOpenCode) ExportData(t *testing.T, id string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(o.folder, "export-"+id+".json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// SlowExports makes each list and export take seconds longer (a
// fraction, as sleep takes it), as a large session's export does.
func (o FakeOpenCode) SlowExports(t *testing.T, seconds string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(o.folder, "slow"), []byte(seconds), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TouchDB changes OpenCode's database (OPENCODE_DB's, as the fake prints
// it), as OpenCode writing a message does.
func (o FakeOpenCode) TouchDB(t *testing.T) {
	t.Helper()
	db := filepath.Join(os.Getenv(xdgDataHomeEnv), "opencode", "opencode.db")
	switch v := os.Getenv(openCodeDBEnv); {
	case filepath.IsAbs(v):
		db = v
	case v != "":
		db = filepath.Join(filepath.Dir(db), v)
	}
	if err := os.MkdirAll(filepath.Dir(db), 0o700); err != nil {
		t.Fatal(err)
	}
	main, err := os.OpenFile(db, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_ = main.Close()
	f, err := os.OpenFile(db+"-wal", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("x"); err != nil {
		t.Fatal(err)
	}
}
