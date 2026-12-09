package codex

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"
)

// Fake secrets the CLI's built-in rules find: an AWS access key ID and a
// database URL with a password. Split so that scanners of this source don't.
var (
	fakeAWSKey   = "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	fakeDBSecret = "Tr0ub4dor" + "-x9q"
	fakeDBURL    = "postgres://stream:" + fakeDBSecret + "@db.internal:5432/app"
)

// withSecrets is content with the fake secrets in its prompts.
func withSecrets(content string) string {
	content = strings.ReplaceAll(content, `"text":"list the files"`, `"text":"deploy with `+fakeAWSKey+`"`)
	return strings.ReplaceAll(content, `"text":"and again"`, `"text":"psql `+fakeDBURL+`"`)
}

// A session of one file streams from the file Codex saves, nothing copied
// into the checkout.
func TestFollowRolloutReadsTheFileItself(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	tr, _ := f.starter.first()
	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	got, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.Stat(f.r.Path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(got, want) {
		t.Fatalf("the stream reads %s, want Codex's file %s", file.Name(), f.r.Path)
	}
	if _, err := os.Lstat(filepath.Join(append([]string{f.cfg.Repo}, logDir...)...)); !os.IsNotExist(err) {
		t.Fatalf("the checkout has a Codex log folder: %v", err)
	}
}

// streamedRecords is what sessionsource makes of a transcript: each line
// redacted alone, then fed to the Codex adapter; the records encoded.
func streamedRecords(t *testing.T, data []byte) []string {
	t.Helper()
	a := transcript.NewCodexRolloutAdapter()
	var out []string
	for _, l := range bytes.SplitAfter(data, []byte("\n")) {
		if len(l) == 0 {
			continue
		}
		r, err := redact.JSONLBytes(l)
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range a.Feed(r.Bytes()) {
			b, err := json.Marshal(rec)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, string(b))
		}
	}
	return out
}

// A resumed session's log holds its files' lines redacted, line by line as
// sessionsource redacts them: no secret is written to the checkout, a line
// redacted again is unchanged, so the stream's records from the log are
// those it makes of the files themselves.
func TestRolloutChainLogIsRedacted(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	first := metaLine(cfg.Repo, "") + withSecrets(rolloutTurns)
	resumed := withSecrets(resumedTurn(cfg.Repo))
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), first)
	writeRollout(t, cfg, "2030/01/03", continuationName("2030-01-03T09-00-00", windowID), resumed)
	if !strings.Contains(first, fakeAWSKey) || !strings.Contains(resumed, fakeDBSecret) {
		t.Fatal("the fixture has no secrets")
	}
	c, err := openChain(cfg, Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo})
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	if _, err := c.sync(); err != nil {
		t.Fatal(err)
	}
	log, err := os.ReadFile(logPathOf(cfg.Repo, rolloutLogName(rolloutID)))
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
		if bytes.Contains(log, []byte(secret)) {
			t.Errorf("the log holds the secret %q", secret)
		}
	}
	if !bytes.Contains(log, []byte(redact.RedactedPlaceholder)) {
		t.Errorf("the log has no placeholder:\n%s", log)
	}
	again, err := redact.JSONLBytes(log)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(again.Bytes(), log) {
		t.Errorf("redacting the log again changed it")
	}
	raw, logged := streamedRecords(t, []byte(first+resumed)), streamedRecords(t, log)
	if strings.Join(raw, "\n") != strings.Join(logged, "\n") || len(raw) == 0 {
		t.Fatalf("the records differ\nfrom the files %q\nfrom the log   %q", raw, logged)
	}
	if info, err := os.Stat(logPathOf(cfg.Repo, rolloutLogName(rolloutID))); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 { // Windows has no such modes
		t.Fatalf("the log's mode: %v %v, want 0600", info, err)
	}
}

// A line over the limit is logged as an empty line, as sessionsource
// streams it, and reported once; the lines around it are logged whole.
func TestRolloutChainLogsALongLineEmpty(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	rep := &reports{}
	cfg.Report = rep.report
	long := `{"type":"event_msg","payload":{"type":"agent_message","message":"` + strings.Repeat("x", 300<<10) + `"}}` + "\n"
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+long+rolloutTurns)
	writeRollout(t, cfg, "2030/01/03", continuationName("2030-01-03T09-00-00", windowID), resumedTurn(cfg.Repo)+long)
	c, err := openChain(cfg, Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo})
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	c.maxLine = 200 << 10
	if _, err := c.sync(); err != nil {
		t.Fatal(err)
	}
	log, err := os.ReadFile(logPathOf(cfg.Repo, rolloutLogName(rolloutID)))
	if err != nil {
		t.Fatal(err)
	}
	if want := metaLine(cfg.Repo, "") + "\n" + rolloutTurns + resumedTurn(cfg.Repo) + "\n"; string(log) != want {
		t.Fatalf("logged %d bytes, want %d: the long lines empty, the others whole", len(log), len(want))
	}
	if n := rep.count("is over"); n != 1 {
		t.Fatalf("reported the long lines %d times, want once: %q", n, rep.all())
	}
}

// The log folder or the log being a link is refused: nothing is written
// through it.
func TestRolloutChainRefusesALinkedLog(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns)
	writeRollout(t, cfg, "2030/01/03", continuationName("2030-01-03T09-00-00", windowID), resumedTurn(cfg.Repo))
	logs := filepath.Join(append([]string{cfg.Repo}, logDir...)...)
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.Symlink(outside, logPathOf(cfg.Repo, rolloutLogName(rolloutID))); err != nil {
		t.Fatal(err)
	}
	if c, err := openChain(cfg, Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}); err == nil {
		c.close()
		t.Fatal("a linked log was opened")
	}
	if _, err := os.Lstat(outside); !os.IsNotExist(err) {
		t.Fatalf("written through the link: %v", err)
	}
}

// A continuation that appears before the stream started (the first prompt
// not saved yet) makes the stream start on the log: one stream, the files'
// lines in order.
func TestFollowRolloutContinuationBeforeTheStream(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", ""))
	waitFor(t, "the waiting report", func() bool { return f.reports.count(reportWaiting) == 1 })
	resumed := resumedTurn(f.cfg.Repo)
	writeRollout(t, f.cfg, dayFolder(time.Now()), continuationName("2030-01-03T09-00-00", windowID), resumed)
	waitFor(t, "the continuation followed", func() bool { return f.reports.count("following its continuation") == 1 })
	f.append(t, rolloutTurns)
	want := metaLine("", "") + rolloutTurns + resumed
	waitFor(t, "the stream on the log", func() bool { return f.starter.count() == 1 && string(f.streamed(t)) == want })
	tr, _ := f.starter.first()
	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if filepath.Base(file.Name()) != rolloutLogName(rolloutID) {
		t.Fatalf("the stream reads %s, want the session's log", file.Name())
	}
}

func TestDesktopArchiveRejectsDifferentFileAtSameName(t *testing.T) {
	home := t.TempDir()
	const day = "2030/01/02"
	const name = "rollout.jsonl"
	dir := filepath.Join(home, rolloutsFolder, day)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(dir, name)
	if err := os.WriteFile(original, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(original)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(original, original+".old"); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(home, archivedFolder)
	if err := os.Mkdir(archive, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(archive, name), []byte("other thread"), 0600); err != nil {
		t.Fatal(err)
	}
	cf := chainFile{day: day, name: name, original: info}
	if f, err := cf.open(home); err == nil {
		f.Close()
		t.Fatal("opened a different file under the archived name")
	}
}
