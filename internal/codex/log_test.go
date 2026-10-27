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
	item := map[string]any{keyType: typeCommand, "id": id}
	if status != "" {
		item["status"] = status
	}
	params, err := json.Marshal(map[string]any{keyItem: item, fieldThreadID: threadA, keyTurnID: "t1"})
	if err != nil {
		panic(err)
	}
	return logEntry{Op: opItem, Method: method, Params: params}
}

// historyEntry is a history line for an item with status (none if "") in a
// turn with turnStatus.
func historyEntry(id, status, turnStatus string) logEntry {
	item := map[string]any{keyType: typeAgent, "id": id, keyText: "hi"}
	if status != "" {
		item["status"] = status
	}
	raw, err := json.Marshal(item)
	if err != nil {
		panic(err)
	}
	return logEntry{Op: opHistory, TurnID: "t1", TurnStatus: turnStatus, At: historyAt, Item: raw}
}

func TestItemCompleted(t *testing.T) {
	t.Parallel()
	rawStatus := historyEntry("a", "", "inProgress")
	rawStatus.Item = json.RawMessage(`{"type":"mcpToolCall","id":"a","status":{"kind":"odd"}}`)
	rawStatusDone := rawStatus
	rawStatusDone.TurnStatus = statusCompleted
	for name, tc := range map[string]struct {
		e    logEntry
		want bool
	}{
		"item/completed":                         {itemEntry(methodItemCompleted, "a", statusCompleted), true},
		"item/completed, failed":                 {itemEntry(methodItemCompleted, "a", "failed"), true},
		"item/completed, no status":              {itemEntry(methodItemCompleted, "a", ""), true},
		"item/started":                           {itemEntry(methodItemStarted, "a", "inProgress"), false},
		"history completed, open turn":           {historyEntry("a", statusCompleted, "inProgress"), true},
		"history failed":                         {historyEntry("a", "failed", statusCompleted), true},
		"history declined, open turn":            {historyEntry("a", "declined", "inProgress"), true},
		"history final status, other spelling":   {historyEntry("a", "Declined", "inProgress"), false},
		"history inProgress, open turn":          {historyEntry("a", "inProgress", "inProgress"), false},
		"history inProgress, completed turn":     {historyEntry("a", "inProgress", statusCompleted), true},
		"history inProgress, interrupted turn":   {historyEntry("a", "inProgress", "interrupted"), true},
		"history no status, turn done":           {historyEntry("a", "", statusCompleted), true},
		"history no status, turn failed":         {historyEntry("a", "", "failed"), true},
		"history no status, turn open":           {historyEntry("a", "", "inProgress"), false},
		"history no status, turn status empty":   {historyEntry("a", "", ""), false},
		"history status not a string, open turn": {rawStatus, false},
		"history status not a string, turn done": {rawStatusDone, true},
		"text":                                   {logEntry{Op: opText, ItemID: "a", Text: "x"}, false},
		"output":                                 {logEntry{Op: opOutput, ItemID: "a", Text: "x"}, false},
		keyModel:                                 {logEntry{Op: opModel, Model: "m"}, false},
		"history without an item":                {logEntry{Op: opHistory, TurnStatus: statusCompleted}, false},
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
	if id := entryItemID(historyEntry("b", "", statusCompleted)); id != "b" {
		t.Errorf("history line: %q", id)
	}
	if id := entryItemID(logEntry{Op: opText, ItemID: "c"}); id != "c" {
		t.Errorf("text line: %q", id)
	}
}

func readLines(t *testing.T, repo string) []string {
	t.Helper()
	f, err := openRead(repo, threadA)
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
		{Op: opModel, At: historyAt, Model: testModel},
		itemEntry(methodItemStarted, cmd1, "inProgress"),
		{Op: opOutput, ItemID: cmd1, At: deltaAt, Text: "out"},
		itemEntry(methodItemCompleted, cmd1, statusCompleted),
		historyEntry("msg1", "", statusCompleted),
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
	for _, id := range []string{threadA, threadB} {
		if p := logPath(repo, id); p != filepath.Join(repo, ".entire", "tmp", "codex", id+".jsonl") {
			t.Fatalf("logPath = %s", p)
		}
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
	if err := l.append(historyEntry("msg2", "", statusCompleted)); err != nil {
		t.Fatal(err)
	}
	if !l.completed("msg2") {
		t.Error("msg2 not completed after its completed history line")
	}

	lines := readLines(t, repo)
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
	if err := l.append(itemEntry(methodItemCompleted, "a", statusCompleted)); err != nil {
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
	if err := l.append(itemEntry(methodItemCompleted, "b", statusCompleted)); err != nil {
		t.Fatal(err)
	}
	lines := readLines(t, repo)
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
	// Lines larger than one small write: two writers must never interleave.
	big := strings.Repeat("x", 8192)
	var wg sync.WaitGroup
	for g := range 2 {
		wg.Go(func() {
			for i := range per {
				id := fmt.Sprintf("g%d-%d", g, i)
				e := logEntry{Op: opText, ItemID: id, Text: big}
				if i%2 == 1 {
					e = itemEntry(methodItemCompleted, id, statusCompleted)
				}
				if err := l.append(e); err != nil {
					t.Error(err)
					return
				}
				if l.completed(id) != (i%2 == 1) {
					t.Errorf("completed(%s) wrong", id)
				}
			}
		})
	}
	wg.Wait()
	lines := readLines(t, repo)
	if len(lines) != 2*per {
		t.Fatalf("%d lines, want %d", len(lines), 2*per)
	}
	for i, line := range lines {
		var e logEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil || (e.Op == opText && e.Text != big) {
			t.Fatalf("line %d is torn: %v", i, err)
		}
	}
}

// A failed append may leave part of a line: every later append fails too.
func TestLogAppendErrorIsSticky(t *testing.T) {
	t.Parallel()
	l, err := openLog(t.TempDir(), threadA)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.f.Close(); err != nil {
		t.Fatal(err)
	}
	first := l.append(itemEntry(methodItemCompleted, "a", statusCompleted))
	if first == nil {
		t.Fatal("append to a closed file succeeded")
	}
	if l.completed("a") {
		t.Fatal("a failed append marked its item completed")
	}
	if err := l.append(logEntry{Op: opModel, Model: "m"}); !errors.Is(err, first) {
		t.Fatalf("later append: %v, want the first error %v", err, first)
	}
}

// The last line, whole JSON without its newline, still counts, and is ended.
func TestLogReopenKeepsUnendedLastLine(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	l, err := openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.close()
	line, err := json.Marshal(itemEntry(methodItemCompleted, "a", statusCompleted))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logPath(repo, threadA), line, 0o600); err != nil {
		t.Fatal(err)
	}
	l, err = openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if !l.completed("a") {
		t.Fatal("the unended last line was not read back")
	}
	data, err := os.ReadFile(logPath(repo, threadA))
	if err != nil || string(data) != string(line)+"\n" {
		t.Fatalf("log = %q, %v; want the line ended", data, err)
	}
}

// Lines over the limit are skipped on read-back, whole or unended.
func TestLogReopenSkipsLongLines(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	long := itemEntry(methodItemCompleted, "long", statusCompleted)
	long.At = strings.Repeat("x", 200<<10) // over the limit below, and the reader's buffer
	short := itemEntry(methodItemCompleted, "short", statusCompleted)
	last := itemEntry(methodItemCompleted, "last", statusCompleted)
	last.At = long.At
	var data []byte
	for _, e := range []logEntry{long, short, last} {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		data = append(append(data, b...), '\n')
	}
	data = data[:len(data)-1] // the long last line is unended
	l, err := openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.close()
	if err := os.WriteFile(logPath(repo, threadA), data, 0o600); err != nil {
		t.Fatal(err)
	}
	l, err = openLogLimit(repo, threadA, 100<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if l.completed("long") || l.completed("last") || !l.completed("short") {
		t.Fatalf("completed: long %v, short %v, last %v", l.completed("long"), l.completed("short"), l.completed("last"))
	}
	if err := l.append(itemEntry(methodItemCompleted, "next", statusCompleted)); err != nil {
		t.Fatal(err)
	}
	lines := readLines(t, repo)
	var e logEntry
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &e); err != nil || entryItemID(e) != "next" {
		t.Fatalf("line after an unended long line: %v", err)
	}
	// Under the default limit the same lines all count.
	l2, err := openLog(repo, threadA)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.close()
	if !l2.completed("long") || !l2.completed("last") {
		t.Fatal("lines under the default limit skipped")
	}
}

// A line over the limit is refused and nothing is written; the log goes on.
func TestLogRefusesLongLines(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	l, err := openLogLimit(repo, threadA, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if err := l.append(logEntry{Op: opText, ItemID: "a", Text: strings.Repeat("x", 2000)}); !errors.Is(err, errLineTooLong) {
		t.Fatalf("long line: %v", err)
	}
	if err := l.append(itemEntry(methodItemCompleted, "b", statusCompleted)); err != nil {
		t.Fatalf("next append: %v", err)
	}
	if lines := readLines(t, repo); len(lines) != 1 {
		t.Fatalf("log = %q", lines)
	}
}
