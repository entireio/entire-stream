package grok

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	rootID  = "01a2c884-bc1e-7363-8f1f-000000000001"
	subID   = "01a2c884-bc1e-7363-8f1f-000000000002"
	otherID = "01a2c884-bc1e-7363-8f1f-000000000003"
	longID  = "01a2c884-bc1e-7363-8f1f-000000000004"
	childID = "01a2c884-bc1e-7363-8f1f-000000000005"
	freshID = "01a2c884-bc1e-7363-8f1f-000000000006"
)

// put writes a session run in cwd into the group named group, age ago.
func put(t *testing.T, cfg Config, group, id, cwd, kind string, age time.Duration) string {
	t.Helper()
	dir := filepath.Join(cfg.Home, sessionsFolder, group, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	cwdJSON, err := json.Marshal(cwd)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, summaryFile), `{"info":{"id":"`+id+`","cwd":`+string(cwdJSON)+`},"session_kind":"`+kind+`"}`)
	file := filepath.Join(dir, updatesFile)
	write(t, file, "{}\n")
	when := time.Now().Add(-age)
	if err := os.Chtimes(file, when, when); err != nil {
		t.Fatal(err)
	}
	return file
}

func write(t *testing.T, file, content string) {
	t.Helper()
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func testConfig(t *testing.T) Config {
	t.Helper()
	repo, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return Config{Repo: repo, Home: t.TempDir()}
}

// Only the checkout's own sessions are found: not a neighbour's, nor a
// subagent's; one in a folder whose name Grok shortened is.
func TestSessionsOfTheCheckout(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	sub, neighbour := filepath.Join(cfg.Repo, "a b@c"), cfg.Repo+"-2"
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	put(t, cfg, groupName(cfg.Repo), rootID, cfg.Repo, "headless", 3*time.Hour)
	put(t, cfg, groupName(cfg.Repo), subID, cfg.Repo, kindSubagent, time.Hour)
	put(t, cfg, groupName(sub), childID, sub, "", 2*time.Hour)
	put(t, cfg, groupName(neighbour), otherID, neighbour, "", time.Hour)
	put(t, cfg, "slug-1234", longID, cfg.Repo, "", 4*time.Hour)
	write(t, filepath.Join(cfg.Home, sessionsFolder, "slug-1234", groupPathFile), cfg.Repo+"\n")

	listed, err := List(cfg)
	if err != nil || len(listed) != 3 || listed[0].ID != childID || listed[1].ID != rootID || listed[2].ID != longID {
		t.Fatalf("List = %+v (err %v)", listed, err)
	}
	if s, err := Latest(cfg, cfg.Repo); err != nil || s.ID != rootID {
		t.Errorf("Latest at the root = %q (err %v), want its own newest", s.ID, err)
	}
	for id, want := range map[string]error{rootID: nil, childID: nil, longID: nil, subID: ErrSubagent, otherID: ErrUnknownSession, "my title": ErrInvalidID} {
		if s, err := Locate(cfg, id); !errors.Is(err, want) || (want == nil && s.ID != id) {
			t.Errorf("Locate(%s) = %q, %v; want %v", id, s.ID, err, want)
		}
	}
}

// Where a new session is expected is where Grok 1.0.122 put one.
func TestExpect(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	dir := filepath.Join(cfg.Repo, "a b@c")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := Expect(cfg, dir, freshID)
	if err != nil || filepath.Base(filepath.Dir(filepath.Dir(s.File))) != groupName(cfg.Repo)+url.PathEscape(string(filepath.Separator))+"a%20b%40c" {
		t.Errorf("Expect = %q (err %v)", s.File, err)
	}
	if _, err := Expect(cfg, filepath.Dir(cfg.Repo), freshID); err == nil {
		t.Error("a folder outside the checkout was accepted")
	}
	if _, err := Expect(cfg, dir, "title"); !errors.Is(err, ErrInvalidID) {
		t.Errorf("err = %v, want ErrInvalidID", err)
	}
}

func TestLocateRefusesALink(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	file := put(t, cfg, groupName(cfg.Repo), rootID, cfg.Repo, "", 0)
	if err := os.Rename(file, file+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(file+".real", file); err != nil {
		t.Skip("no symbolic links here")
	}
	if _, err := Locate(cfg, rootID); !errors.Is(err, ErrNotRegular) {
		t.Errorf("err = %v, want ErrNotRegular", err)
	}
}

// putHost writes a Grok 2 session run in cwd into the project folder, age ago.
func putHost(t *testing.T, cfg Config, project, id, cwd string, age time.Duration) string {
	t.Helper()
	meta, err := json.Marshal(map[string]any{"sessionId": id, "workspacePaths": []string{cwd}})
	if err != nil {
		t.Fatal(err)
	}
	session := filepath.Join(cfg.Home, hostFolder, sessionsFolder, id)
	dir := filepath.Join(cfg.Home, hostFolder, projectsFolder, project, transcriptsFolder, id)
	for _, d := range []string{session, dir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write(t, filepath.Join(session, hostMetaFile), string(meta))
	file := filepath.Join(dir, id+".jsonl")
	write(t, file, "{}\n")
	when := time.Now().Add(-age)
	if err := os.Chtimes(file, when, when); err != nil {
		t.Fatal(err)
	}
	return file
}

// Grok 2's sessions are found beside Grok 1's, and one both wrote is listed
// once, as the one written last.
func TestGrok2Sessions(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	neighbour := cfg.Repo + "-2"
	moved := putHost(t, cfg, projectName(cfg.Repo), rootID, cfg.Repo, time.Hour)
	put(t, cfg, groupName(cfg.Repo), rootID, cfg.Repo, "", 5*time.Hour)
	put(t, cfg, groupName(cfg.Repo), childID, cfg.Repo, "", 3*time.Hour)
	putHost(t, cfg, "shortened-0cb6c1f1246d9116", longID, cfg.Repo, 2*time.Hour)
	putHost(t, cfg, projectName(neighbour), otherID, neighbour, time.Minute)
	// A subagent: its transcript is below its parent's.
	sub := putHost(t, cfg, projectName(cfg.Repo), subID, cfg.Repo, time.Minute)
	subagents := filepath.Join(filepath.Dir(moved), "subagents")
	if err := os.Mkdir(subagents, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Dir(sub), filepath.Join(subagents, subID)); err != nil {
		t.Fatal(err)
	}

	listed, err := List(cfg)
	if err != nil || len(listed) != 3 || listed[0].ID != rootID || listed[1].ID != longID || listed[2].ID != childID {
		t.Fatalf("List = %+v (err %v)", listed, err)
	}
	for id, want := range map[string]error{rootID: nil, longID: nil, childID: nil, subID: ErrUnknownSession, otherID: ErrUnknownSession} {
		if s, err := Locate(cfg, id); !errors.Is(err, want) || (want == nil && s.ID != id) {
			t.Errorf("Locate(%s) = %q, %v; want %v", id, s.ID, err, want)
		}
	}
	if s, err := Locate(cfg, rootID); err != nil || s.File != moved {
		t.Errorf("Locate = %q (err %v), want the newer file %q", s.File, err, moved)
	}
	cfg.Launch = 1
	if s, err := Locate(cfg, rootID); err != nil || s.grok2 {
		t.Errorf("a session of both resumed in Grok 1 is followed at %q (err %v)", s.File, err)
	}
	if _, err := Locate(cfg, longID); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("Grok 1 resuming Grok 2's session: %v", err)
	}
	if s, err := Latest(cfg, cfg.Repo); err != nil || s.ID != childID {
		t.Errorf("Grok 1's Latest = %q (err %v), want its own newest", s.ID, err)
	}

	cfg.Launch = 2
	if s, err := Latest(cfg, cfg.Repo); err != nil || s.ID != rootID {
		t.Errorf("Grok 2's Latest = %q (err %v), want the newest of both", s.ID, err)
	}
	inProject := func(id string) string {
		return filepath.Join(cfg.Home, hostFolder, projectsFolder, projectName(cfg.Repo), transcriptsFolder, id, id+".jsonl")
	}
	if s, err := Locate(cfg, childID); err != nil || s.File != inProject(childID) {
		t.Errorf("a Grok 1 session resumed in Grok 2 is followed at %q (err %v)", s.File, err)
	}
	if s, err := Expect(cfg, cfg.Repo, freshID); err != nil || s.File != inProject(freshID) {
		t.Errorf("Expect = %q (err %v)", s.File, err)
	}
}
