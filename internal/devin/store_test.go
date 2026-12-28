package devin

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func readLog(t *testing.T, repo string) []byte {
	t.Helper()
	data, err := os.ReadFile(logPath(repo, testID))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func update(t *testing.T, repo string, keep bool, shown ...snapshot) bool {
	t.Helper()
	return updates(t, repo, keep, shown)
}

// updates is one run's updates of the log, and whether the last wrote.
func updates(t *testing.T, repo string, keep bool, looks ...[]snapshot) (changed bool) {
	t.Helper()
	l, err := openLog(repo, testID)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	for _, shown := range looks {
		if changed, err = l.update(shown, keep); err != nil {
			t.Fatal(err)
		}
	}
	return changed
}

func user(id, text string) snapshot { return snapshot{ID: id, Role: roleUser, Text: text} }

func TestLogWritesChangesAndDrops(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	a, b, c := user("a", "one"), user("b", "two"), user("c", "three")
	says := func() string { return say(fold(t, newAdapter().Feed(readLog(t, repo)))) }
	if !update(t, repo, false, a, b) || update(t, repo, false, a, b) {
		t.Error("only the first update has anything to write")
	}
	if !update(t, repo, true, c) || says() != "user: one\nuser: two\nuser: three" {
		t.Errorf("messages that may still be there were taken back:\n%s", says())
	}
	if update(t, repo, false, a, c) {
		t.Error("an earlier run's message was taken back")
	}
	if !updates(t, repo, false, []snapshot{a, b, c}, []snapshot{a, c}) || says() != "user: one\nuser: three" {
		t.Errorf("b left the conversation:\n%s", says())
	}
	if !update(t, repo, false, a, b, c) || says() != "user: one\nuser: two\nuser: three" {
		t.Errorf("b came back:\n%s", says())
	}
	if n := bytes.Count(readLog(t, repo), []byte("\n")); n != 5 {
		t.Errorf("%d lines, want a, b, c, b's drop and b", n)
	}
}

func TestLogRecoversFromAWriteCutShort(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	update(t, repo, false, user("a", "one"), user("b", "two"))
	log := readLog(t, repo)
	if err := os.WriteFile(logPath(repo, testID), log[:len(log)-5], 0o600); err != nil {
		t.Fatal(err)
	}
	update(t, repo, false, user("a", "one"), user("b", "two"))
	if s := say(fold(t, newAdapter().Feed(readLog(t, repo)))); s != saidTwo {
		t.Errorf("after the repair:\n%s", s)
	}
}

// The log is redacted, and redaction leaves the recorded IDs, which tell
// messages and calls apart, alone.
func TestLogIsRedacted(t *testing.T) {
	t.Parallel()
	const secret = "AKIAYRWQG5EJLPZLBYNP"
	repo := t.TempDir()
	r := fixture(t, "resumed.json")
	all := shown(t, r.rows(), r.Head)
	all[0].Text = "key=" + secret
	all[1].Tools[0].Input = []byte(`{"file_path":"/repo/x","content":"` + secret + `"}`)
	all[1].Tools[0].Result.Output = "wrote " + secret
	update(t, repo, false, all...)
	log := readLog(t, repo)
	if bytes.Contains(log, []byte(secret)) {
		t.Errorf("the log holds a secret:\n%s", log)
	}
	for _, s := range all {
		if !bytes.Contains(log, []byte(s.ID)) {
			t.Errorf("message ID %s was redacted", s.ID)
		}
		for _, c := range s.Tools {
			if !bytes.Contains(log, []byte(c.ID)) {
				t.Errorf("call ID %s was redacted", c.ID)
			}
		}
	}
	made, _ := snapshots([]node{{message: []byte(`{"role":"user","content":"no ID","metadata":{"is_user_input":true}}`)}})
	update(t, repo, true, made...)
	if !bytes.Contains(readLog(t, repo), []byte(made[0].ID)) {
		t.Error("a made-up ID was redacted")
	}
}

func TestLogFolderIsPrivateAndNeverALink(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("modes and links are Unix's")
	}
	repo := t.TempDir()
	update(t, repo, false, user("a", "one"))
	for path, want := range map[string]os.FileMode{logPath(repo, testID): 0o600, filepath.Dir(logPath(repo, testID)): 0o700} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s has mode %o, want %o", path, got, want)
		}
	}
	for _, link := range strings.Split(LogFolder+"/"+logName(testID), "/") {
		repo, elsewhere := t.TempDir(), t.TempDir()
		path := repo
		for _, name := range strings.Split(LogFolder+"/"+logName(testID), "/") {
			path = filepath.Join(path, name)
			if name == link {
				if err := os.Symlink(filepath.Join(elsewhere, "x"), path); err != nil {
					t.Fatal(err)
				}
				break
			}
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Mkdir(filepath.Join(elsewhere, "x"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := createLog(repo, testID); err == nil {
			t.Errorf("%s was followed as a link", link)
		}
	}
}

// A message that didn't change is redacted again once at most; one that did,
// or came back, is written redacted.
func TestLogRedactsOnlyWhatChanged(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	if err := createLog(repo, testID); err != nil {
		t.Fatal(err)
	}
	l, err := openLog(repo, testID)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	const secret = "ghp_Zq8Lr2Vn5Xc7Bm1Kd4Wt9Yh3Js6Pf0Ga2Ue5"
	was := snapshot{ID: "m", Role: roleUser, Text: "one"}
	is := snapshot{ID: "m", Role: roleUser, Text: "token " + secret}
	for i, step := range []struct {
		shown  []snapshot
		writes bool
		cached bool
	}{
		{[]snapshot{was}, true, false},
		{[]snapshot{was}, false, true},
		{[]snapshot{was}, false, true},
		{[]snapshot{is}, true, false},
		{[]snapshot{is}, false, true},
		{nil, true, true},
		{[]snapshot{is}, true, false},
	} {
		wrote, err := l.update(step.shown, false)
		_, cached := l.checked["m"]
		if err != nil || wrote != step.writes || cached != step.cached {
			t.Errorf("step %d: wrote %v, remembered %v, %v; want %v, %v", i, wrote, cached, err, step.writes, step.cached)
		}
	}
	data, err := os.ReadFile(logPath(repo, testID))
	if err != nil || bytes.Contains(data, []byte(secret)) || bytes.Count(data, []byte("REDACTED")) != 2 {
		t.Errorf("%v, logged:\n%s", err, data)
	}
}
