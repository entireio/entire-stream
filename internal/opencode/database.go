package opencode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
)

// OpenCode names its database file (OpenCode 1's Database.path, OpenCode
// 2's databasePath): OPENCODE_DB when set, a relative one under its data
// folder; else opencode.db for a release build (the channels latest, beta,
// prod and, on OpenCode 2, dev and next) or with
// OPENCODE_DISABLE_CHANNEL_DB; else opencode-<channel>.db. The channel is
// built into opencode, so only opencode can say it: `opencode db path`
// (OpenCode 1 from 1.2.4) and `opencode debug paths db` (OpenCode 2) print
// the file and start no server. OpenCode 2's opens no database. OpenCode
// 1.2.x runs, before any command, `db path` included, a one-time migration
// of its old JSON sessions into the database when <data>/opencode.db (that
// name, whatever the channel) is missing, creating that file as it starts:
// a migration cut short by a timeout is rolled back, but the file stays,
// so OpenCode never migrates again and the old sessions are lost to it.
// So OpenCode 1 is asked only when <data>/opencode.db is there.

const (
	// defaultDB is a release build's database file, in its data folder.
	defaultDB = "opencode.db"
	// dbEnv moves OpenCode's database file.
	dbEnv = "OPENCODE_DB"
	// memoryDB is OPENCODE_DB's in-memory database: no file.
	memoryDB = ":memory:"
	// maxDBPath bounds opencode's answer: one path.
	maxDBPath = 64 << 10
)

// FindDatabase is OpenCode's database file, absolute: as opencode prints
// it (dbPathArgs), else, when it can't be asked or its answer isn't one
// absolute path without control characters, as OPENCODE_DB names it, else
// DataDir's opencode.db; Config.Report says when opencode's answer wasn't
// had, and which file is watched instead. An in-memory database
// (OPENCODE_DB=:memory:) is an error: OpenCode keeps nothing another
// opencode can export.
func FindDatabase(ctx context.Context, cfg Config) (string, error) {
	report := cfg.Report
	if report == nil {
		report = func(string) {}
	}
	db, why := "", ""
	switch args := dbPathArgs(cfg.Version); {
	case args == nil:
		why = "opencode " + cmpVersion(cfg.Version) + " isn't asked"
	case cfg.Version.V1 && !exists(filepath.Join(cfg.DataDir, defaultDB)):
		why = "OpenCode 1 isn't asked before " + filepath.Join(cfg.DataDir, defaultDB) + " exists (asking would start its one-time migration)"
	default:
		ctx, cancel := context.WithTimeout(ctx, versionTimeout)
		out, err := run(ctx, cfg, cfg.Repo, maxDBPath, args)
		cancel()
		line := string(bytes.TrimSpace(out))
		switch {
		case err != nil:
			why = err.Error()
		case line == memoryDB || filepath.IsAbs(line) && strings.IndexFunc(line, unicode.IsControl) < 0:
			db = line
		default:
			why = "opencode " + strings.Join(args, " ") + " printed no absolute path"
		}
	}
	if db == "" {
		db = databaseFromEnv(cfg.DataDir)
		if db != memoryDB {
			report("Could not read OpenCode's database path from opencode (" + why + "); watching " + db)
		}
	}
	if db == memoryDB {
		return "", fmt.Errorf("opencode: %s=%s keeps OpenCode's sessions in memory, where nothing can export them: unset it to stream", dbEnv, memoryDB)
	}
	if !filepath.IsAbs(db) {
		return "", errors.New("opencode: OpenCode's database is not an absolute path")
	}
	return filepath.Clean(db), nil
}

// cmpVersion is v as said in a message.
func cmpVersion(v Version) string {
	if v.Raw == "" {
		return "(version unreadable)"
	}
	return v.Raw
}

// exists reports whether there is something at path.
func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// databaseFromEnv is OpenCode's database file as OPENCODE_DB names it (a
// relative one under dataDir), else dataDir's opencode.db: what a release
// build uses.
func databaseFromEnv(dataDir string) string {
	db := os.Getenv(dbEnv)
	switch {
	case db == "":
		return filepath.Join(dataDir, defaultDB)
	case db == memoryDB || filepath.IsAbs(db):
		return db
	}
	return filepath.Join(dataDir, db)
}

// dbPathArgs are the arguments that make opencode print its database file,
// or nil when the version can't be trusted to take them: an older OpenCode
// 1, or a version unread, would take `db path` for the TUI and a project.
func dbPathArgs(v Version) []string {
	switch {
	case v.Guessed:
		return nil
	case !v.V1:
		return []string{"debug", "paths", "db"}
	case atLeast(v.Raw, 1, 2, 4):
		return []string{"db", "path"}
	}
	return nil
}

// atLeast reports whether version raw (vX.Y.Z, as Version.Raw) is
// major.minor.patch or later.
func atLeast(raw string, major, minor, patch int) bool {
	m := semverPattern.FindStringSubmatch(raw)
	if m == nil {
		return false
	}
	have := [3]int{}
	for i := range have {
		have[i], _ = strconv.Atoi(m[i+1]) //nolint:errcheck // digits, by the pattern
	}
	want := [3]int{major, minor, patch}
	for i := range have {
		if have[i] != want[i] {
			return have[i] > want[i]
		}
	}
	return true
}
