package devin

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite" // the "sqlite" driver, in pure Go
)

// busyMillis is how long a read waits for Devin's own write.
const busyMillis = 2000

// createGrace is how long a database not in write-ahead mode is left alone.
const createGrace = 3 * time.Second

// errNoSession: the database has no session of the ID.
var errNoSession = errors.New("no such session in Devin's database")

// database is Devin's session database, opened for one look: held open, it
// would keep Devin from folding its write-ahead log back when it exits.
type database struct {
	db *sql.DB
	tx *sql.Tx // one snapshot, while Devin goes on writing
}

// openDatabase opens the database file at path, read only: it is never
// created or changed. (SQLite may leave an empty -wal and -shm file beside
// it, as it does for any reader.)
func openDatabase(ctx context.Context, path string) (*database, error) {
	uri := (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath()
	if strings.HasPrefix(uri, "//") {
		uri = "//" + uri // a Windows share: SQLite would read its server as the URI's
	}
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(%d)", uri, busyMillis))
	if err != nil {
		return nil, fmt.Errorf("open Devin's database: %w", err)
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open Devin's database: %w", err)
	}
	return &database{db: db, tx: tx}, nil
}

// errBeingCreated: Devin's first run hasn't finished creating the database.
var errBeingCreated = errors.New("the database is being created")

// beingCreated reports whether the database at path isn't there yet, or was
// written just now and isn't in write-ahead mode. Devin's switch to that mode
// fails while anyone reads the database, so entire stream must not be the
// first to open it. One that stays in another mode, as Devin's does on a
// network file system, is read once it was left alone for createGrace.
func beingCreated(path string) bool {
	f, err := os.Open(path) //nolint:gosec // Devin's database, read by SQLite the same
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	defer f.Close()
	// Byte 18 of SQLite's file header, the write version: 2 is write-ahead.
	version := make([]byte, 1)
	if _, err := f.ReadAt(version, 18); err == nil && version[0] == 2 {
		return false
	}
	info, err := f.Stat()
	return err == nil && time.Since(info.ModTime()) < createGrace
}

func (d *database) close() {
	_ = d.tx.Rollback() //nolint:errcheck // nothing was written
	_ = d.db.Close()
}

// folder is the folder Devin last ran session id in: it changes when the
// session goes on in another one.
func (d *database) folder(ctx context.Context, id string) (string, error) {
	var dir string
	err := d.tx.QueryRowContext(ctx, `SELECT working_directory FROM sessions WHERE id = ?`, id).Scan(&dir)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errNoSession
	}
	if err != nil {
		return "", fmt.Errorf("read the session's folder: %w", err)
	}
	return dir, nil
}

// conversation is session id's conversation (forest.conversation), up to the
// newest message Devin points to. seen is what earlier looks found of it.
func (d *database) conversation(ctx context.Context, id string, seen *seenRows) (messages []node, whole bool, err error) {
	var head sql.NullInt64
	err = d.tx.QueryRowContext(ctx, `SELECT main_chain_id FROM sessions WHERE id = ?`, id).Scan(&head)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, errNoSession
	}
	if err != nil {
		return nil, false, fmt.Errorf("read the session: %w", err)
	}
	if !head.Valid {
		return nil, true, nil // no message yet
	}
	if err := d.findSummaries(ctx, id, seen); err != nil {
		return nil, false, fmt.Errorf("read the session's messages: %w", err)
	}
	f := forest{summaries: seen.summaries}
	if f.parents, err = d.parents(ctx, id); err != nil {
		return nil, false, fmt.Errorf("read the session's messages: %w", err)
	}
	load, err := d.tx.PrepareContext(ctx, `SELECT chat_message, COALESCE(metadata, '') FROM message_nodes WHERE session_id = ? AND node_id = ?`)
	if err != nil {
		return nil, false, fmt.Errorf("read the session's messages: %w", err)
	}
	defer load.Close()
	f.load = func(at int64) (node, error) {
		n := node{id: at}
		var metadata string
		if err := load.QueryRowContext(ctx, id, at).Scan(&n.message, &metadata); err != nil {
			return node{}, fmt.Errorf("read a message: %w", err)
		}
		n.summarizedFrom = summarizedFrom(metadata)
		return n, nil
	}
	return f.conversation(&head.Int64)
}

// parents is every node's parent (forest).
func (d *database) parents(ctx context.Context, id string) (map[int64]*int64, error) {
	rows, err := d.tx.QueryContext(ctx, `SELECT node_id, parent_node_id FROM message_nodes WHERE session_id = ?`, id)
	if err != nil {
		return nil, err //nolint:wrapcheck // the caller wraps it
	}
	defer rows.Close()
	parents := map[int64]*int64{}
	for rows.Next() {
		var at int64
		var parent sql.NullInt64
		if err := rows.Scan(&at, &parent); err != nil {
			return nil, err //nolint:wrapcheck // the caller wraps it
		}
		parents[at] = nil
		if parent.Valid {
			parents[at] = &parent.Int64
		}
	}
	return parents, rows.Err() //nolint:wrapcheck // the caller wraps it
}

// seenRows is what looks at a session keep for the next one: the summaries
// in its rows so far. Finding them reads every row whole, and Devin stores a
// long conversation many times over, so each row is read for it once.
type seenRows struct {
	upTo      int64 // the last row looked at
	summaries summaries
}

// findSummaries adds the summaries of the rows added since the last look.
func (d *database) findSummaries(ctx context.Context, id string, seen *seenRows) error {
	var last sql.NullInt64
	if err := d.tx.QueryRowContext(ctx, `SELECT MAX(row_id) FROM message_nodes WHERE session_id = ?`, id).Scan(&last); err != nil {
		return err //nolint:wrapcheck // the caller wraps it
	}
	rows, err := d.tx.QueryContext(ctx, `SELECT chat_message, metadata FROM message_nodes WHERE session_id = ? AND row_id > ? AND metadata LIKE '%"summarized_from"%'`, id, seen.upTo)
	if err != nil {
		return err //nolint:wrapcheck // the caller wraps it
	}
	defer rows.Close()
	found := summaries{}
	for rows.Next() {
		var n node
		var metadata string
		if err := rows.Scan(&n.message, &metadata); err != nil {
			return err //nolint:wrapcheck // the caller wraps it
		}
		if from := summarizedFrom(metadata); from != nil && n.messageID() != "" {
			found[n.messageID()] = *from
		}
	}
	if err := rows.Err(); err != nil {
		return err //nolint:wrapcheck // the caller wraps it
	}
	if seen.summaries == nil {
		seen.summaries = summaries{}
	}
	maps.Copy(seen.summaries, found)
	seen.upTo = max(seen.upTo, last.Int64)
	return nil
}

// summarizedFrom is the node a compaction's summary was made from, by its
// row's metadata; nil for any other row.
func summarizedFrom(metadata string) *int64 {
	var m struct {
		From *int64 `json:"summarized_from"`
	}
	if json.Unmarshal([]byte(metadata), &m) != nil {
		return nil
	}
	return m.From
}
