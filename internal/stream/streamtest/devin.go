package streamtest

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"testing"
	"time"

	_ "modernc.org/sqlite" // the "sqlite" driver
)

// DevinID is the session of the recorded fixtures (FakeDevin.Store).
const DevinID = "snapdragon-layer"

// recordedTime is a time in the fixtures, whose second turn starts at
// secondTurn.
var recordedTime = regexp.MustCompile(`2026-12-27T01:1\d:[\d.]+Z`)

const secondTurn = "2026-12-27T01:12:0"

// devinSessionsDirEnv moves the folder of Devin's databases.
const devinSessionsDirEnv = "DEVIN_SESSIONS_DIR"

// FakeDevin is a stand-in for devin: the program, which writes nothing, and
// the session database a test writes for it as Devin does.
type FakeDevin struct {
	FakeRun

	Bin   string // the program, to put first on PATH
	RanIn string // the folder it ran in (pwd -P), once it ran
	quit  string // it exits, with the code this file holds, once it is there
	db    *sql.DB
}

// NewFakeDevin is a fake devin that records its arguments and where it runs,
// then runs until Quit. Devin's data folder is moved into a test folder
// (DEVIN_SESSIONS_DIR), never the developer's own.
func NewFakeDevin(t *testing.T) *FakeDevin {
	t.Helper()
	base := t.TempDir()
	d := &FakeDevin{RanIn: filepath.Join(base, "pwd"), quit: filepath.Join(base, "quit")}
	d.Command, d.ArgsFile = "devin", filepath.Join(base, "args")
	d.Bin = Script(t, "devin", `printf '%s\n' "$@" > '`+d.ArgsFile+`'
pwd -P > '`+d.RanIn+`.tmp' && mv '`+d.RanIn+`.tmp' '`+d.RanIn+`'
i=0
while [ ! -s '`+d.quit+`' ]; do
	i=$((i+1)); [ $i -gt 1200 ] && exit 99
	sleep 0.05
done
exit "$(cat '`+d.quit+`')"
`)
	folder := filepath.Join(base, "sessions", "cli")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv(devinSessionsDirEnv, filepath.Join(base, "sessions"))
	t.Setenv("DEVIN_SESSION_STORE", "")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(folder)+"/sessions.db?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	d.db = db
	// The part of Devin CLI 3000.18.13's database entire stream reads.
	d.exec(t, `CREATE TABLE sessions (id TEXT PRIMARY KEY, working_directory TEXT NOT NULL, created_at INTEGER NOT NULL,
		last_activity_at INTEGER NOT NULL, main_chain_id INTEGER, hidden INTEGER NOT NULL DEFAULT 0);
	CREATE TABLE message_nodes (row_id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, node_id INTEGER NOT NULL,
		parent_node_id INTEGER, chat_message TEXT NOT NULL, created_at INTEGER NOT NULL, metadata TEXT, UNIQUE(session_id, node_id))`)
	return d
}

func (d *FakeDevin) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := d.db.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatal(err)
	}
}

// AtOnce makes what write stores appear at once.
func (d *FakeDevin) AtOnce(t *testing.T, write func()) {
	t.Helper()
	d.exec(t, `BEGIN`) // on the one connection
	write()
	d.exec(t, `COMMIT`)
}

// Ran reports whether the program runs, or ran.
func (d *FakeDevin) Ran() bool {
	_, err := os.Stat(d.RanIn)
	return err == nil
}

// Quit makes the program exit with code.
func (d *FakeDevin) Quit(t *testing.T, code string) {
	t.Helper()
	if err := os.WriteFile(d.quit, []byte(code), 0o600); err != nil {
		t.Fatal(err)
	}
}

// Store writes session id, run in dir and last active at active, as recorded
// in fixture of the internal/devin package's testdata ("first-turn.json",
// "resumed.json"), but with its first turn sent at first and its second at
// second. Rows stored before stay.
func (d *FakeDevin) Store(t *testing.T, id, dir string, active int64, fixture string, first, second time.Time) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot find the Devin fixtures")
	}
	data, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", "devin", "testdata", fixture))
	if err != nil {
		t.Fatal(err)
	}
	var recorded struct {
		Head  int64 `json:"main_chain_id"`
		Nodes []struct {
			ID      int64           `json:"node_id"`
			Parent  *int64          `json:"parent_node_id"`
			Created int64           `json:"created_at"`
			Message json.RawMessage `json:"chat_message"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(data, &recorded); err != nil {
		t.Fatal(err)
	}
	d.exec(t, `INSERT INTO sessions (id, working_directory, created_at, last_activity_at) VALUES (?, ?, ?, ?)
		ON CONFLICT DO UPDATE SET last_activity_at = excluded.last_activity_at`, id, dir, active, active)
	for _, n := range recorded.Nodes {
		message := recordedTime.ReplaceAllStringFunc(string(n.Message), func(at string) string {
			sent := first
			if at >= secondTurn {
				sent = second
			}
			return sent.UTC().Format(time.RFC3339Nano)
		})
		d.exec(t, `INSERT INTO message_nodes (session_id, node_id, parent_node_id, chat_message, created_at) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT DO NOTHING`, id, n.ID, n.Parent, message, n.Created)
	}
	d.exec(t, `UPDATE sessions SET main_chain_id = ? WHERE id = ?`, recorded.Head, id)
}
