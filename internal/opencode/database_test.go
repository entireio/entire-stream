package opencode

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const (
	testV2 = "v2.2.6"
	askV2  = "debug paths db" // OpenCode 2's command for its database file
)

var v2Version = Version{Raw: testV2}

// fakeDBPath is a fake opencode that prints answer for `db path` and
// `debug paths db` (fails when it is ""), noting each call in calls.
func fakeDBPath(t *testing.T, answer string) (bin, calls string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fake opencode is a shell script")
	}
	base := t.TempDir()
	bin, calls = filepath.Join(base, "opencode"), filepath.Join(base, "calls")
	script := `#!/bin/sh
echo "$*" >> '` + calls + `'
case "$*" in
"db path"|"debug paths db") [ -n '` + answer + `' ] && { printf '%b\n' '` + answer + `'; exit 0; };;
esac
echo "Error: unexpected $*" >&2; exit 2
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin, calls
}

// The database is the file opencode names (its release channel's, which
// only it knows), asked only of a version known to take the command, and
// of OpenCode 1 only once its opencode.db is there (asking would start its
// one-time migration); else OPENCODE_DB's (relative: in the data folder),
// else opencode.db. Each fallback is reported, with the file watched.
func TestFindDatabase(t *testing.T) {
	base := t.TempDir()
	data := filepath.Join(base, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(data, defaultDB)
	channel := filepath.Join(data, "opencode-dev.db")
	elsewhere := filepath.Join(base, "elsewhere.db")
	v1 := Version{V1: true, Raw: "v1.18.33"}
	v2 := v2Version
	for _, tt := range []struct {
		name    string
		answer  string // opencode's
		env     string // OPENCODE_DB
		version Version
		noDB    bool // <data>/opencode.db is missing
		want    string
		asked   string // the command asked, if any
		why     string // in the report of a fallback; "" for none
	}{
		{"OpenCode 2 names its channel's", channel, "", v2, false, channel, askV2, ""},
		{"OpenCode 2 is asked before its database exists", channel, "", v2, true, channel, askV2, ""},
		{"OpenCode 1 names its channel's", channel, "", v1, false, channel, "db path", ""},
		{"OpenCode 1 from 1.2.4", channel, "", Version{V1: true, Raw: "v1.2.4"}, false, channel, "db path", ""},
		{"OpenCode 1 isn't asked before opencode.db exists", channel, "", v1, true, marker, "", "one-time migration"},
		{"an older OpenCode 1 isn't asked", channel, "", Version{V1: true, Raw: "v1.2.3"}, false, marker, "", "isn't asked"},
		{"a version unread isn't asked", channel, "", Version{Guessed: true}, false, marker, "", "isn't asked"},
		{"a failed answer: OPENCODE_DB, relative", "", "mine.db", v2, false, filepath.Join(data, "mine.db"), askV2, "exit status 2"},
		{"a failed answer: OPENCODE_DB, absolute", "", elsewhere, v2, false, elsewhere, askV2, "exit status 2"},
		{"an answer not a path", "db.sqlite", "", v2, false, marker, askV2, "no absolute path"},
		{"an answer with a control character", channel + "\x1b[2J", "", v2, false, marker, askV2, "no absolute path"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(dbEnv, tt.env)
			_ = os.Remove(marker) // missing already
			if !tt.noDB {
				if err := os.WriteFile(marker, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			bin, calls := fakeDBPath(t, tt.answer)
			var reports []string
			cfg := Config{Repo: t.TempDir(), Bin: bin, Version: tt.version, DataDir: data, Report: func(s string) { reports = append(reports, s) }}
			got, err := FindDatabase(t.Context(), cfg)
			if err != nil || got != tt.want {
				t.Fatalf("FindDatabase = %q, %v; want %q", got, err, tt.want)
			}
			ran, _ := os.ReadFile(calls) //nolint:errcheck // missing: never ran
			if got := strings.TrimSpace(string(ran)); got != tt.asked {
				t.Errorf("opencode ran with %q, want %q", got, tt.asked)
			}
			switch {
			case tt.why == "" && len(reports) != 0:
				t.Errorf("reported %q", reports)
			case tt.why != "" && (len(reports) != 1 || !strings.Contains(reports[0], "Could not read OpenCode's database path from opencode") ||
				!strings.Contains(reports[0], tt.why) || !strings.HasSuffix(reports[0], "; watching "+tt.want)):
				t.Errorf("reported %q, want one saying %q and watching %s", reports, tt.why, tt.want)
			}
		})
	}
}

// An in-memory database keeps nothing an export can read: refused, said why.
func TestFindDatabaseRefusesMemory(t *testing.T) {
	for _, answer := range []string{memoryDB, ""} {
		t.Setenv(dbEnv, memoryDB)
		bin, _ := fakeDBPath(t, answer)
		cfg := Config{Repo: t.TempDir(), Bin: bin, Version: v2Version, DataDir: t.TempDir()}
		if _, err := FindDatabase(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "OPENCODE_DB=:memory:") {
			t.Errorf("answer %q: err = %v", answer, err)
		}
	}
}
