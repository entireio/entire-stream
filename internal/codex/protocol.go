package codex

// The daemon requests the stream sends. Callers bound each with a timeout.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// fieldThreadID is the requests' thread parameter.
const fieldThreadID = "threadId"

// idPattern is a generic UUID (Codex's thread IDs are UUIDv7), lower case
// only, so an ID is also a safe, unique file name.
var idPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// validID reports whether id is a thread ID we accept.
func validID(id string) bool { return idPattern.MatchString(id) }

func checkID(id string) error {
	if !validID(id) {
		return fmt.Errorf("%w: %q", ErrInvalidID, id)
	}
	return nil
}

// Thread is the part of the daemon's Thread the stream reads.
type Thread struct {
	ID        string `json:"id"`
	CWD       string `json:"cwd"`
	CreatedAt int64  `json:"createdAt"` // Unix seconds
	UpdatedAt int64  `json:"updatedAt"` // Unix seconds
	Model     string `json:"model"`
	Name      string `json:"name"`
	// Source is raw: a subagent's source is an object, others are strings
	// ("cli", "vscode", …).
	Source         json.RawMessage `json:"source"`
	ThreadSource   string          `json:"threadSource"` // "user"; "thread_title" for the title thread
	Ephemeral      bool            `json:"ephemeral"`
	ParentThreadID string          `json:"parentThreadId"` // set only for subagents
	Path           string          `json:"path"`           // the rollout file; nullable and unstable
}

// subagent reports whether th is a subagent's thread: a parent, or a
// source that is an object with a subAgent key ({"custom": …} is not).
func (th Thread) subagent() bool {
	if th.ParentThreadID != "" {
		return true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(th.Source, &obj) == nil {
		_, ok := obj["subAgent"]
		return ok
	}
	var s string
	return json.Unmarshal(th.Source, &s) == nil && strings.HasPrefix(s, "subAgent")
}

// Turn is one turn of thread/turns/list, its items as the daemon sent them.
type Turn struct {
	ID          string            `json:"id"`
	Status      string            `json:"status"`      // inProgress, completed, …
	StartedAt   int64             `json:"startedAt"`   // Unix seconds
	CompletedAt int64             `json:"completedAt"` // Unix seconds; 0 while open
	Items       []json.RawMessage `json:"items"`
}

// maxPages bounds a paged listing against a daemon repeating its cursor.
const maxPages = 10000

// loadedThreads is every page of thread/loaded/list: the threads the daemon
// has loaded. IDs that aren't UUIDs are dropped.
func loadedThreads(ctx context.Context, c *conn) ([]string, error) {
	var ids []string
	var cursor *string
	for range maxPages {
		var r struct {
			Data       []string `json:"data"`
			NextCursor *string  `json:"nextCursor"`
		}
		if err := c.call(ctx, "thread/loaded/list", map[string]any{"cursor": cursor}, &r); err != nil {
			return nil, err
		}
		for _, id := range r.Data {
			if validID(id) {
				ids = append(ids, id)
			}
		}
		if r.NextCursor == nil || *r.NextCursor == "" || (cursor != nil && *cursor == *r.NextCursor) {
			break
		}
		cursor = r.NextCursor
	}
	return ids, nil
}

// readThread reads a thread's metadata without its turns: read-only, it
// neither subscribes nor loads the thread.
func readThread(ctx context.Context, c *conn, id string) (Thread, error) {
	if err := checkID(id); err != nil {
		return Thread{}, err
	}
	var r struct {
		Thread Thread `json:"thread"`
	}
	if err := c.call(ctx, "thread/read", map[string]any{fieldThreadID: id, "includeTurns": false}, &r); err != nil {
		return Thread{}, err
	}
	if r.Thread.ID != id {
		return Thread{}, fmt.Errorf("thread/read %s: the daemon answered thread %q", id, r.Thread.ID)
	}
	return r.Thread, nil
}

// codeInvalidRequest is the code of the daemon's errors about threads.
const codeInvalidRequest = -32600

// daemonError reports whether err is the daemon's error whose message
// starts with prefix (with its usual code, when it has one).
func daemonError(err error, prefix string) bool {
	var re *rpcError
	return errors.As(err, &re) && strings.HasPrefix(re.Message, prefix) &&
		(re.Code == 0 || re.Code == codeInvalidRequest)
}

// listLimit is the most threads listThreads reads.
const listLimit = 200

// rootSourceKinds are thread/list's source kinds other than subagents'
// (ThreadSourceKind values; accepted by the real 0.164 daemon).
var rootSourceKinds = []string{"cli", "vscode", "exec", "appServer", "unknown"}

// interactiveSourceKinds are the kinds Codex's own resume --last picks
// from.
var interactiveSourceKinds = []string{"cli", "vscode"}

// listThreads returns one page (listLimit threads, from cursor: "" for the
// first) of the non-subagent threads of the given source kinds whose cwd is
// exactly one of cwds (every folder's for none), newest first by update,
// and the next page's cursor ("" after the last).
func listThreads(ctx context.Context, c *conn, cwds, kinds []string, cursor string) (threads []Thread, next string, err error) {
	var r struct {
		Data       []Thread `json:"data"`
		NextCursor *string  `json:"nextCursor"`
	}
	params := map[string]any{"sortKey": "updated_at", "limit": listLimit, "sourceKinds": kinds}
	if len(cwds) > 0 {
		params["cwd"] = cwds
	}
	if cursor != "" {
		params["cursor"] = cursor
	}
	if err := c.call(ctx, "thread/list", params, &r); err != nil {
		return nil, "", err
	}
	for _, th := range r.Data {
		if validID(th.ID) && !th.subagent() {
			threads = append(threads, th)
		}
	}
	if r.NextCursor != nil && *r.NextCursor != cursor {
		next = *r.NextCursor
	}
	return threads, next, nil
}

// subscribe subscribes the connection to a loaded thread's notifications
// (thread/resume without its turns) and returns the thread's model.
func subscribe(ctx context.Context, c *conn, id string) (string, error) {
	if err := checkID(id); err != nil {
		return "", err
	}
	var r struct {
		Model string `json:"model"`
	}
	if err := c.call(ctx, "thread/resume", map[string]any{fieldThreadID: id, "excludeTurns": true}, &r); err != nil {
		return "", err
	}
	return r.Model, nil
}

// unsubscribe ends the connection's subscription to a thread.
func unsubscribe(ctx context.Context, c *conn, id string) error {
	if err := checkID(id); err != nil {
		return err
	}
	return c.call(ctx, "thread/unsubscribe", map[string]any{fieldThreadID: id}, nil)
}

// historyPage is the number of turns per thread/turns/list page.
const historyPage = 10

// turnsPage reads one page of a thread's turns, oldest first, with full
// items, from cursor ("" for the first page). next is "" after the last.
func turnsPage(ctx context.Context, c *conn, id, cursor string) (turns []Turn, next string, err error) {
	if err := checkID(id); err != nil {
		return nil, "", err
	}
	var cur *string
	if cursor != "" {
		cur = &cursor
	}
	var r struct {
		Data       []Turn  `json:"data"`
		NextCursor *string `json:"nextCursor"`
	}
	if err := c.call(ctx, "thread/turns/list", map[string]any{
		fieldThreadID: id, "itemsView": "full", "sortDirection": "asc", "limit": historyPage, "cursor": cur,
	}, &r); err != nil {
		return nil, "", err
	}
	if r.NextCursor != nil && *r.NextCursor != cursor {
		next = *r.NextCursor
	}
	return r.Data, next, nil
}
