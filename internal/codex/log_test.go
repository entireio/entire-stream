package codex

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// itemEntry is an item line for an item notification of method.
func itemEntry(method, id, status string) logEntry {
	item := map[string]any{"type": "commandExecution", "id": id}
	if status != "" {
		item["status"] = status
	}
	params, err := json.Marshal(map[string]any{"item": item, "threadId": threadA, "turnId": "t1"})
	if err != nil {
		panic(err)
	}
	return logEntry{Op: opItem, Method: method, Params: params}
}

// historyEntry is a history line for an item with status (none if "") in a
// turn with turnStatus.
func historyEntry(id, status, turnStatus string) logEntry {
	item := map[string]any{"type": "agentMessage", "id": id, "text": "hi"}
	if status != "" {
		item["status"] = status
	}
	raw, err := json.Marshal(item)
	if err != nil {
		panic(err)
	}
	return logEntry{Op: opHistory, TurnID: "t1", TurnStatus: turnStatus, At: "2026-10-25T10:00:00.000Z", Item: raw}
}

func TestItemCompleted(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		e    logEntry
		want bool
	}{
		"item/completed":                {itemEntry(methodItemCompleted, "a", "completed"), true},
		"item/completed, failed":        {itemEntry(methodItemCompleted, "a", "failed"), true},
		"item/completed, no status":     {itemEntry(methodItemCompleted, "a", ""), true},
		"item/started":                  {itemEntry(methodItemStarted, "a", "inProgress"), false},
		"history completed":             {historyEntry("a", "completed", "inProgress"), true},
		"history failed":                {historyEntry("a", "failed", "completed"), true},
		"history declined":              {historyEntry("a", "declined", "inProgress"), true},
		"history other casing":          {historyEntry("a", "Declined", "inProgress"), true},
		"history snake casing":          {historyEntry("a", "COMPLETED", "inProgress"), true},
		"history inProgress":            {historyEntry("a", "inProgress", "completed"), false},
		"history no status, turn done":  {historyEntry("a", "", "completed"), true},
		"history no status, turn fails": {historyEntry("a", "", "failed"), true},
		"history no status, turn open":  {historyEntry("a", "", "inProgress"), false},
		"text":                          {logEntry{Op: opText, ItemID: "a", Text: "x"}, false},
		"output":                        {logEntry{Op: opOutput, ItemID: "a", Text: "x"}, false},
		"model":                         {logEntry{Op: opModel, Model: "m"}, false},
		"history without an item":       {logEntry{Op: opHistory, TurnStatus: "completed"}, false},
	} {
		if got := itemCompleted(tc.e); got != tc.want {
			t.Errorf("%s: itemCompleted = %v, want %v", name, got, tc.want)
		}
	}
}

func TestEntryItemID(t *testing.T) {
	t.Parallel()
	if id := entryItemID(itemEntry(methodItemStarted, "a", "")); id != "a" {
		t.Errorf("item line: %q", id)
	}
	if id := entryItemID(historyEntry("b", "", "completed")); id != "b" {
		t.Errorf("history line: %q", id)
	}
	if id := entryItemID(logEntry{Op: opText, ItemID: "c"}); id != "c" {
		t.Errorf("text line: %q", id)
	}
}

func readLines(t *testing.T, repo, id string) []string {
	t.Helper()
	f, err := openRead(repo, id)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

const cmd1 = "cmd1"

func TestLogAppendAndReopen(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	l, err := openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	entries := []logEntry{
		{Op: opModel, At: "2026-10-25T10:00:00.000Z", Model: "gpt-test"},
		itemEntry(methodItemStarted, cmd1, "inProgress"),
		{Op: opOutput, ItemID: cmd1, At: "2026-10-25T10:00:01.000Z", Text: "out"},
		itemEntry(methodItemCompleted, cmd1, "completed"),
		historyEntry("msg1", "", "completed"),
		historyEntry("msg2", "", "inProgress"),
	}
	for _, e := range entries {
		if err := l.append(e); err != nil {
			t.Fatal(err)
		}
	}
	for id, want := range map[string]bool{cmd1: true, "msg1": true, "msg2": false, "none": false} {
		if l.completed(id) != want {
			t.Errorf("completed(%s) = %v before reopen", id, !want)
		}
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}

	path := logPath(repo, threadA)
	if path != filepath.Join(repo, ".entire", "tmp", "codex", threadA+".jsonl") {
		t.Fatalf("logPath = %s", path)
	}
	for p, want := range map[string]os.FileMode{path: 0o600, filepath.Dir(path): 0o700} {
		if info, err := os.Stat(p); err != nil || info.Mode().Perm() != want {
			t.Fatalf("%s mode = %v, %v; want %v", p, info.Mode().Perm(), err, want)
		}
	}

	l, err = openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	for id, want := range map[string]bool{cmd1: true, "msg1": true, "msg2": false} {
		if l.completed(id) != want {
			t.Errorf("completed(%s) = %v after reopen", id, !want)
		}
	}
	if err := l.append(historyEntry("msg2", "", "completed")); err != nil {
		t.Fatal(err)
	}
	if !l.completed("msg2") {
		t.Error("msg2 not completed after its completed history line")
	}

	lines := readLines(t, repo, threadA)
	if len(lines) != len(entries)+1 {
		t.Fatalf("%d lines, want %d", len(lines), len(entries)+1)
	}
	for i, e := range entries {
		var got logEntry
		if err := json.Unmarshal([]byte(lines[i]), &got); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		if got.Op != e.Op || got.Method != e.Method || got.ItemID != e.ItemID || got.Text != e.Text ||
			got.Model != e.Model || got.TurnStatus != e.TurnStatus || !bytes.Equal(got.Params, e.Params) ||
			!bytes.Equal(got.Item, e.Item) {
			t.Fatalf("line %d = %s, want %+v", i, lines[i], e)
		}
	}
}

// A torn last line (a crash mid-append) doesn't stop a reopen.
func TestLogReopenSkipsBadLines(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	l, err := openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.append(itemEntry(methodItemCompleted, "a", "completed")); err != nil {
		t.Fatal(err)
	}
	_ = l.close()
	f, err := os.OpenFile(logPath(repo, threadA), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("{\"op\":\"item\",\"meth"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	l, err = openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if !l.completed("a") {
		t.Fatal("completed set lost")
	}
	// The next line starts on a line of its own.
	if err := l.append(itemEntry(methodItemCompleted, "b", "completed")); err != nil {
		t.Fatal(err)
	}
	lines := readLines(t, repo, threadA)
	var last logEntry
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil || entryItemID(last) != "b" {
		t.Fatalf("line after a torn one = %q (%v)", lines[len(lines)-1], err)
	}
}

func TestLogRefusesInvalidID(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	for _, id := range []string{"", "../x", "01A17007-0000-7000-8000-00000000000A", "x.jsonl"} {
		if _, err := openLog(repo, id); !errors.Is(err, ErrInvalidID) {
			t.Errorf("openLog(%q): %v", id, err)
		}
		if _, err := openRead(repo, id); !errors.Is(err, ErrInvalidID) {
			t.Errorf("openRead(%q): %v", id, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(repo, ".entire")); !os.IsNotExist(err) {
		t.Fatal("an invalid ID created the state folder")
	}
}

func TestLogRefusesLinks(t *testing.T) {
	t.Parallel()
	mkdir := func(t *testing.T, p string) {
		t.Helper()
		if err := os.MkdirAll(p, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link := func(t *testing.T, target, p string) {
		t.Helper()
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
	}
	cases := map[string]func(t *testing.T, repo, elsewhere string){
		".entire": func(t *testing.T, repo, elsewhere string) {
			link(t, elsewhere, filepath.Join(repo, ".entire"))
		},
		".entire/tmp/codex": func(t *testing.T, repo, elsewhere string) {
			mkdir(t, filepath.Join(repo, ".entire", "tmp"))
			link(t, elsewhere, filepath.Join(repo, ".entire", "tmp", "codex"))
		},
		"the log file": func(t *testing.T, repo, elsewhere string) {
			mkdir(t, filepath.Join(repo, ".entire", "tmp", "codex"))
			target := filepath.Join(elsewhere, "log")
			if err := os.WriteFile(target, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			link(t, target, logPath(repo, threadA))
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repo, elsewhere := t.TempDir(), t.TempDir()
			setup(t, repo, elsewhere)
			if l, err := openLog(repo, threadA); err == nil {
				_ = l.close()
				t.Fatal("openLog went through a link")
			}
			if f, err := openRead(repo, threadA); err == nil {
				_ = f.Close()
				t.Fatal("openRead went through a link")
			}
			entries, err := os.ReadDir(elsewhere)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if info, err := e.Info(); err != nil || (e.Name() != "log" || info.Size() != 0) {
					t.Fatalf("wrote outside the checkout: %s", e.Name())
				}
			}
		})
	}
}

func TestLogConcurrentAppends(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	l, err := openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	const per = 200
	big := strings.Repeat("x", 8192) // larger than a pipe buffer: no torn lines
	var wg sync.WaitGroup
	for g := range 2 {
		wg.Go(func() {
			for i := range per {
				e := logEntry{Op: opText, ItemID: fmt.Sprintf("g%d-%d", g, i), Text: big}
				if err := l.append(e); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	lines := readLines(t, repo, threadA)
	if len(lines) != 2*per {
		t.Fatalf("%d lines, want %d", len(lines), 2*per)
	}
	for i, line := range lines {
		var e logEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil || e.Text != big {
			t.Fatalf("line %d is torn: %v", i, err)
		}
	}
}
