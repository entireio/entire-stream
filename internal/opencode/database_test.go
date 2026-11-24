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
"db path"|"debug paths db") [ -n '` + answer + `' ] && { echo '` + answer + `'; exit 0; };;
esac
echo "Error: unexpected $*" >&2; exit 2
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin, calls
}

// The database is the file opencode names (its release channel's, which
// only it knows), asked only of a version known to take the command; else
// OPENCODE_DB's (relative: in the data folder), else opencode.db.
func TestFindDatabase(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	channel := filepath.Join(data, "opencode-dev.db")
	elsewhere := filepath.Join(t.TempDir(), "elsewhere.db")
	v2 := v2Version
	for _, tt := range []struct {
		name    string
		answer  string // opencode's
		env     string // OPENCODE_DB
		version Version
		want    string
		asked   string // the command asked, if any
	}{
		{"OpenCode 2 names its channel's", channel, "", v2, channel, askV2},
		{"OpenCode 1 names its channel's", channel, "", Version{V1: true, Raw: "v1.18.33"}, channel, "db path"},
		{"OpenCode 1 from 1.2.4", channel, "", Version{V1: true, Raw: "v1.2.4"}, channel, "db path"},
		{"an older OpenCode 1 isn't asked", channel, "", Version{V1: true, Raw: "v1.2.3"}, filepath.Join(data, "opencode.db"), ""},
		{"a version unread isn't asked", channel, "", Version{Guessed: true}, filepath.Join(data, "opencode.db"), ""},
		{"a failed answer: OPENCODE_DB, relative", "", "mine.db", v2, filepath.Join(data, "mine.db"), askV2},
		{"a failed answer: OPENCODE_DB, absolute", "", elsewhere, v2, elsewhere, askV2},
		{"an answer not a path", "db.sqlite", "", v2, filepath.Join(data, "opencode.db"), askV2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(dbEnv, tt.env)
			bin, calls := fakeDBPath(t, tt.answer)
			cfg := Config{Repo: t.TempDir(), Bin: bin, Version: tt.version, DataDir: data}
			got, err := FindDatabase(t.Context(), cfg)
			if err != nil || got != tt.want {
				t.Fatalf("FindDatabase = %q, %v; want %q", got, err, tt.want)
			}
			ran, _ := os.ReadFile(calls) //nolint:errcheck // missing: never ran
			if got := strings.TrimSpace(string(ran)); got != tt.asked {
				t.Errorf("opencode ran with %q, want %q", got, tt.asked)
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
