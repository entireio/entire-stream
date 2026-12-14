package opencode

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

const testID = "ses_test1"

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// update writes export to session id's log in repo, as a run does, and
// returns how many messages it wrote and dropped.
func update(t *testing.T, repo, id string, export []byte) (changed, drops int) {
	t.Helper()
	l, err := openLog(repo, place{id: id})
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	changed, drops, err = l.update(export)
	if err != nil {
		t.Fatal(err)
	}
	return changed, drops
}

func readLog(t *testing.T, repo, id string) []byte {
	t.Helper()
	data, err := os.ReadFile(logPath(Config{Repo: repo}, id))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// fold is what the stream sends for a log, folded: the package's adapter
// fed the log from line 1, a line at a time, as sessionsource feeds it.
func fold(t *testing.T, log []byte) []byte {
	t.Helper()
	a := newAdapter()
	var records []transcript.Record
	for _, line := range bytes.SplitAfter(log, []byte("\n")) {
		records = append(records, a.Feed(line)...)
	}
	got, err := transcript.Fold(records, transcript.Options{Agent: "opencode"})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// wantFold is what a checkpoint stores for export: transcript.Convert.
func wantFold(t *testing.T, export []byte) []byte {
	t.Helper()
	want, err := transcript.Convert(export, transcript.Options{Agent: "opencode"})
	if err != nil {
		t.Fatal(err)
	}
	if len(want) == 0 {
		t.Fatal("the fixture converts to nothing: it tests nothing")
	}
	return want
}

// A session exported as it grows: a message is written again only when it
// changed (a replacement, not a duplicate: the fold has it once), unchanged
// ones are not, and a revert writes a drop line; what the log streams folds
// to what a checkpoint stores for the last export.
func TestLogWritesChangesAndDrops(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	steps := []struct {
		file           string
		changed, drops int
	}{
		{"v1_1.json", 2, 0}, // msg_u1, msg_a1
		{"v1_1.json", 0, 0}, // the same export: nothing
		{"v1_2.json", 2, 0}, // msg_a1 grew, msg_a2 is new; msg_u1 unchanged
		{"v1_3.json", 3, 0}, // msg_a2 grew, msg_u2 and msg_a3 are new
		{"v1_4.json", 0, 2}, // the revert: msg_u2 and msg_a3 dropped
		{"v1_4.json", 0, 0},
	}
	for _, s := range steps {
		if changed, drops := update(t, repo, testID, fixture(t, s.file)); changed != s.changed || drops != s.drops {
			t.Fatalf("%s: wrote %d and dropped %d, want %d and %d", s.file, changed, drops, s.changed, s.drops)
		}
		if got, want := fold(t, readLog(t, repo, testID)), wantFold(t, fixture(t, s.file)); !bytes.Equal(got, want) {
			t.Fatalf("after %s the log folds to\n%s\nwant\n%s", s.file, got, want)
		}
		if got, want := wantFold(t, LogExport(readLog(t, repo, testID))), wantFold(t, fixture(t, s.file)); !bytes.Equal(got, want) {
			t.Fatalf("after %s the log's export converts to\n%s\nwant\n%s", s.file, got, want)
		}
	}
	log := readLog(t, repo, testID)
	if n := bytes.Count(log, []byte("\n")); n != 9 {
		t.Errorf("the log has %d lines, want 9 (7 snapshots, 2 drops):\n%s", n, log)
	}
	// A reverted message that comes back is written again and restored.
	if changed, _ := update(t, repo, testID, fixture(t, "v1_3.json")); changed != 2 {
		t.Fatalf("restored %d messages, want 2", changed)
	}
	if got, want := fold(t, readLog(t, repo, testID)), wantFold(t, fixture(t, "v1_3.json")); !bytes.Equal(got, want) {
		t.Fatalf("after the restore the log folds to\n%s\nwant\n%s", got, want)
	}
	if got, want := wantFold(t, LogExport(readLog(t, repo, testID))), wantFold(t, fixture(t, "v1_3.json")); !bytes.Equal(got, want) {
		t.Fatalf("after the restore the log's export converts to\n%s\nwant\n%s", got, want)
	}
}

// A run that starts again reads the log it left: unchanged messages are not
// written again, and messages removed while no run streamed (a revert) are
// dropped by the first export.
func TestLogResumesWithoutDuplicates(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	update(t, repo, testID, fixture(t, "v1_3.json"))
	before := readLog(t, repo, testID)
	if changed, drops := update(t, repo, testID, fixture(t, "v1_3.json")); changed+drops != 0 {
		t.Fatalf("a new run wrote %d and dropped %d of an unchanged session", changed, drops)
	}
	if changed, drops := update(t, repo, testID, fixture(t, "v1_4.json")); changed != 0 || drops != 2 {
		t.Fatalf("the revert made while no run streamed: wrote %d, dropped %d, want 0 and 2", changed, drops)
	}
	after := readLog(t, repo, testID)
	if !bytes.HasPrefix(after, before) {
		t.Fatal("the log was rewritten, not appended to")
	}
	if got, want := fold(t, after), wantFold(t, fixture(t, "v1_4.json")); !bytes.Equal(got, want) {
		t.Fatalf("the log folds to\n%s\nwant\n%s", got, want)
	}
	// The drops are read back too: nothing more to drop.
	if changed, drops := update(t, repo, testID, fixture(t, "v1_4.json")); changed+drops != 0 {
		t.Fatalf("wrote %d and dropped %d again", changed, drops)
	}
}

// A log cut short in a line (a write that did not finish) gets its newline
// before the next lines, and the cut message is written again whole.
func TestLogEndsAPartialLine(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	update(t, repo, testID, fixture(t, "v1_1.json"))
	path := logPath(Config{Repo: repo}, testID)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"info":{"id":"msg_a2","ro`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	update(t, repo, testID, fixture(t, "v1_2.json"))
	if got, want := fold(t, readLog(t, repo, testID)), wantFold(t, fixture(t, "v1_2.json")); !bytes.Equal(got, want) {
		t.Fatalf("the log folds to\n%s\nwant\n%s", got, want)
	}
}

// shortWriter writes the first n bytes of the next write, then fails, as a
// full disk does.
type shortWriter struct {
	io.WriteCloser

	n int
}

func (w shortWriter) Write(p []byte) (int, error) {
	n, err := w.WriteCloser.Write(p[:min(w.n, len(p))])
	if err != nil {
		return n, err
	}
	return n, errors.New("no space left on device")
}

// A write that fails partway leaves a partial line; the next write starts
// on a line of its own, so neither the cut message nor the next is lost.
func TestLogRecoversFromAWriteCutShort(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	update(t, repo, testID, fixture(t, "v1_1.json"))
	l, err := openLog(repo, place{id: testID})
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	file := l.f
	l.f = shortWriter{WriteCloser: file, n: 20}
	if _, _, err := l.update(fixture(t, "v1_2.json")); err == nil {
		t.Fatal("the write cut short returned no error")
	}
	l.f = file
	if _, _, err := l.update(fixture(t, "v1_3.json")); err != nil {
		t.Fatal(err)
	}
	if got, want := fold(t, readLog(t, repo, testID)), wantFold(t, fixture(t, "v1_3.json")); !bytes.Equal(got, want) {
		t.Fatalf("the log folds to\n%s\nwant\n%s", got, want)
	}
}

// A second write that fails before writing anything leaves the partial line
// the first one left: the next write still starts on a line of its own, so
// the message cut short is written whole, in its final state.
func TestLogRecoversFromTwoFailedWrites(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	update(t, repo, testID, fixture(t, "v1_1.json"))
	l, err := openLog(repo, place{id: testID})
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	file := l.f
	for _, n := range []int{20, 0} { // a partial line, then nothing
		l.f = shortWriter{WriteCloser: file, n: n}
		if _, _, err := l.update(fixture(t, "v1_2.json")); err == nil {
			t.Fatalf("the write cut at %d returned no error", n)
		}
	}
	l.f = file
	if _, _, err := l.update(fixture(t, "v1_3.json")); err != nil {
		t.Fatal(err)
	}
	if got, want := fold(t, readLog(t, repo, testID)), wantFold(t, fixture(t, "v1_3.json")); !bytes.Equal(got, want) {
		t.Fatalf("the log folds to\n%s\nwant\n%s", got, want)
	}
}

// The lines a write cut short wrote whole are not written again: the next
// write adds only what is missing.
func TestLogWritesNoLineTwiceAfterAWriteCutShort(t *testing.T) {
	t.Parallel()
	whole := t.TempDir()
	update(t, whole, testID, fixture(t, "v1_3.json"))
	want := readLog(t, whole, testID)
	first := bytes.IndexByte(want, '\n') + 1
	if first <= 0 || first == len(want) {
		t.Fatalf("the fixture's log has %d bytes, its first line %d: want two lines or more", len(want), first)
	}
	for _, cut := range []int{first, first + 5} { // after a line, within the next
		repo := t.TempDir()
		l, err := openLog(repo, place{id: testID})
		if err != nil {
			t.Fatal(err)
		}
		file := l.f
		l.f = shortWriter{WriteCloser: file, n: cut}
		if _, _, err := l.update(fixture(t, "v1_3.json")); err == nil {
			t.Fatal("the write cut short returned no error")
		}
		l.f = file
		if _, _, err := l.update(fixture(t, "v1_3.json")); err != nil {
			t.Fatal(err)
		}
		l.close()
		got := readLog(t, repo, testID)
		if cut == first && !bytes.Equal(got, want) {
			t.Errorf("cut after the first line: the log is\n%s\nwant\n%s", got, want)
		}
		if n, m := bytes.Count(got, want[:first]), 1; n != m {
			t.Errorf("cut at %d: the first line is in the log %d times, want %d", cut, n, m)
		}
		if g, w := fold(t, got), wantFold(t, fixture(t, "v1_3.json")); !bytes.Equal(g, w) {
			t.Errorf("cut at %d: the log folds to\n%s\nwant\n%s", cut, g, w)
		}
	}
}

// OpenCode 2 exports (flat typed messages, an idle marker, a compaction)
// are written in the 1.x shape the adapter reads, and fold as Convert does.
func TestLogReadsOpenCode2Exports(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	for _, file := range []string{"v2_1.json", "v2_2.json"} {
		update(t, repo, "ses_test2", fixture(t, file))
		if got, want := fold(t, readLog(t, repo, "ses_test2")), wantFold(t, fixture(t, file)); !bytes.Equal(got, want) {
			t.Fatalf("after %s the log folds to\n%s\nwant\n%s", file, got, want)
		}
	}
}

// A secret in a message never reaches the disk: lines are redacted before
// they are written.
func TestLogIsRedactedBeforeDisk(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	secret := "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	export := strings.Replace(string(fixture(t, "v1_1.json")), "Rename the helper.", "Use key "+secret+" to rename the helper.", 1)
	update(t, repo, testID, []byte(export))
	log := readLog(t, repo, testID)
	if bytes.Contains(log, []byte(secret)) {
		t.Fatalf("the secret is in the log:\n%s", log)
	}
	if !bytes.Contains(log, []byte("to rename the helper")) {
		t.Fatalf("the message is not in the log:\n%s", log)
	}
	if changed, _ := update(t, repo, testID, []byte(export)); changed != 0 {
		t.Errorf("an unchanged message with a secret was written again (%d)", changed)
	}
}

// The log's folder and file are never used through a symbolic link.
func TestLogRefusesLinks(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	elsewhere := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repo, ".entire"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, filepath.Join(repo, ".entire", "tmp")); err != nil {
		t.Fatal(err)
	}
	if _, err := openLog(repo, place{id: testID}); err == nil {
		t.Fatal("a linked .entire/tmp was used")
	}
	repo = t.TempDir()
	if err := createLog(repo, place{id: "ses_other"}); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(elsewhere, "x"), logPath(Config{Repo: repo}, testID)); err != nil {
		t.Fatal(err)
	}
	if _, err := openLog(repo, place{id: testID}); err == nil {
		t.Fatal("a linked log was opened")
	}
	if _, err := os.Stat(filepath.Join(elsewhere, "x")); err == nil {
		t.Fatal("written through the link")
	}
}

// A line longer than the limit is read whole but returned as its newline
// only, none of its tail, and the next line is read as it is; one cut
// short at the end is returned as its last byte, so the log is known to
// end in a partial line.
func TestReadLineDropsALongLine(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 10000) // several of bufio's 4 KiB chunks
	r := bufio.NewReaderSize(strings.NewReader(long+"\n"+`{"info":{"id":"msg_a"}}`+"\n"+long), 16)
	for _, want := range []string{"\n", `{"info":{"id":"msg_a"}}` + "\n", "x"} {
		got, err := readLine(r, 100)
		if err != nil && !errors.Is(err, io.EOF) || string(got) != want {
			t.Fatalf("readLine = %d bytes %.40q, %v; want %q", len(got), got, err, want)
		}
	}
}

// A subagent's log is in its root's folder of the log folder, where List
// (the top folder's files) never sees it; its .parent is written once,
// atomically, and read back; listChildren finds the subagents with a
// .parent, a log or not.
func TestChildLogs(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	child := place{root: testID, id: testChild}
	if err := createLog(repo, child); err != nil {
		t.Fatal(err)
	}
	l, err := openLog(repo, child)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.update(fixture(t, "v1_2.json")); err != nil {
		t.Fatal(err)
	}
	l.close()
	if _, err := os.Stat(filepath.Join(repo, ".entire", "tmp", "opencode", testID+".subagents", testChild+".redacted.jsonl")); err != nil {
		t.Fatalf("no child log: %v", err)
	}
	if got, err := List(repo); err != nil || len(got) != 0 {
		t.Fatalf("List = %+v, %v; want no session (a child is not one)", got, err)
	}
	if err := writeParent(repo, child, testID); err != nil {
		t.Fatal(err)
	}
	if err := writeParent(repo, place{root: testID, id: testChild2}, testID+":agent:"+testChild); err != nil {
		t.Fatal(err)
	}
	if got, err := readParent(repo, child); err != nil || got != testID {
		t.Fatalf("readParent = %q, %v", got, err)
	}
	ids, err := listChildren(repo, testID)
	if err != nil || !slices.Equal(ids, []string{testChild, testChild2}) {
		t.Fatalf("listChildren = %q, %v; want ses_c1 and ses_c2 (one without a log)", ids, err)
	}
	if ids, err := listChildren(repo, "ses_none"); err != nil || len(ids) != 0 {
		t.Fatalf("listChildren of a root without children = %q, %v", ids, err)
	}
}

// The child folder is refused when it is a symbolic link, as the log
// folder is.
func TestChildFolderNoSymlink(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == goosWindows {
		t.Skip("symbolic links")
	}
	repo := t.TempDir()
	dir := filepath.Join(repo, ".entire", "tmp", "opencode")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A link to a sibling stays inside the log folder: only the check of
	// the folder itself refuses it.
	if err := os.Mkdir(filepath.Join(dir, "sibling"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sibling", testChild+".parent"), []byte(testID), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("sibling", filepath.Join(dir, testID+".subagents")); err != nil {
		t.Fatal(err)
	}
	if err := createLog(repo, place{root: testID, id: testChild}); err == nil {
		t.Error("a child log was created through a symbolic link")
	}
	if ids, err := listChildren(repo, testID); err == nil {
		t.Errorf("listChildren read through a symbolic link: %v", ids)
	}
}
