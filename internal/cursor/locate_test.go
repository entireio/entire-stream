package cursor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	id1 = "11111111-1111-4111-8111-111111111111"
	id2 = "22222222-2222-4222-8222-222222222222"
	id3 = "33333333-3333-4333-8333-333333333333"
	id4 = "44444444-4444-4444-8444-444444444444"
)

// testEnv is a checkout with Cursor's data and config folders beside it.
type testEnv struct {
	cfg  Config
	repo string
}

func newTestEnv(t *testing.T) testEnv {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(base, "repo")
	if err := os.MkdirAll(filepath.Join(repo, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	return testEnv{repo: repo, cfg: Config{Repo: repo, DataDir: filepath.Join(base, "data"), ConfigDir: filepath.Join(base, "config")}}
}

// metaJSON is a meta.json as Cursor writes it.
func metaJSON(cwd string, updatedMs int64, hasConversation, subagent bool) string {
	s := fmt.Sprintf(`{"schemaVersion":1,"createdAtMs":1761580000000,"updatedAtMs":%d,"hasConversation":%t,"title":"t"`, updatedMs, hasConversation)
	if subagent {
		s += `,"isSubagent":true`
	}
	if cwd != "" {
		s += fmt.Sprintf(`,"cwd":%q`, cwd)
	}
	return s + "}"
}

// chat writes chat id of the sessions run in bucketDir to Cursor's session
// list: a store.db, and meta (unless "") as its meta.json.
func (e testEnv) chat(t *testing.T, bucketDir, id, meta string) {
	t.Helper()
	dir := filepath.Join(e.cfg.ConfigDir, chatsFolder, bucketName(bucketDir), id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, storeFile), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if meta != "" {
		if err := os.WriteFile(filepath.Join(dir, metaFile), []byte(meta), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// transcript writes session id's transcript, run in cwd, and returns its
// path.
func (e testEnv) transcript(t *testing.T, cwd, id, content string) string {
	t.Helper()
	path := transcriptPath(e.cfg, folderName(cwd), id)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const userLine = `{"role":"user","message":{"content":[{"type":"text","text":"<user_query>\nhi\n</user_query>"}]}}` + "\n"

// Locate finds a session by its chat's meta.json, wherever in the checkout
// it ran, and refuses the others, each with its own error.
func TestLocate(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	sub := filepath.Join(e.repo, "sub")
	e.chat(t, sub, id1, metaJSON(sub, 5, true, false))
	file := e.transcript(t, sub, id1, userLine)
	e.chat(t, "/elsewhere", id2, metaJSON("/elsewhere", 5, true, false))
	e.chat(t, e.repo, id3, "") // no meta.json, in the root's bucket
	e.chat(t, sub, id4, metaJSON(sub, 5, true, true))
	e.transcript(t, e.repo, id4, userLine) // CLI subagent with a transcript must stay excluded
	const ideID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	ideFile := e.transcript(t, e.repo, ideID, userLine) // Cursor IDE session: transcript only, no chat

	s, err := Locate(e.cfg, id1)
	if err != nil || s.ID != id1 || s.Dir != sub || s.File != file {
		t.Fatalf("Locate = %+v, %v; want %s in %s at %s", s, err, id1, sub, file)
	}
	if s, err := Locate(e.cfg, id3); err != nil || s.Dir != e.repo {
		t.Errorf("a chat without meta.json in the root's bucket: %+v, %v; want it in the root", s, err)
	}
	// Locate stays CLI-only (cursor-agent --resume requires a chat in chats/),
	// while LocateAttach also finds Cursor IDE transcripts.
	if _, err := Locate(e.cfg, ideID); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("Locate(IDE session) = %v, want %v", err, ErrUnknownSession)
	}
	if s, err := LocateAttach(e.cfg, ideID); err != nil || s.ID != ideID || s.Dir != e.repo || s.File != ideFile {
		t.Errorf("LocateAttach(IDE session) = %+v, %v; want %s in %s at %s", s, err, ideID, e.repo, ideFile)
	}
	if _, err := LocateAttach(e.cfg, id4); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("LocateAttach(CLI subagent) = %v, want %v", err, ErrUnknownSession)
	}
	if _, err := LocateAttach(e.cfg, id2); !errors.Is(err, ErrOutsideCheckout) {
		t.Errorf("LocateAttach(outside checkout) = %v, want %v", err, ErrOutsideCheckout)
	}
	for _, tt := range []struct {
		id   string
		want error
	}{
		{id2, ErrOutsideCheckout},
		{id4, ErrUnknownSession}, // a subagent
		{"55555555-5555-4555-8555-555555555555", ErrUnknownSession},
		{"1111", ErrInvalidID},
		{"../" + id1, ErrInvalidID},
	} {
		if _, err := Locate(e.cfg, tt.id); !errors.Is(err, tt.want) {
			t.Errorf("Locate(%q) = %v, want %v", tt.id, err, tt.want)
		}
	}
}

// A session ID in several buckets (its chat copied, or its folder renamed)
// is the one whose meta.json was updated last.
func TestLocateInSeveralBuckets(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	sub := filepath.Join(e.repo, "sub")
	e.chat(t, e.repo, id1, metaJSON(e.repo, 5, true, false))
	e.chat(t, sub, id1, metaJSON(sub, 9, true, false))
	e.chat(t, e.repo, id2, metaJSON(e.repo, 9, true, false))
	e.chat(t, sub, id2, metaJSON(sub, 5, true, false))
	for id, want := range map[string]string{id1: sub, id2: e.repo} {
		if s, err := Locate(e.cfg, id); err != nil || s.Dir != want {
			t.Errorf("Locate(%s) = %+v, %v; want it in %s", id, s, err, want)
		}
	}
}

// Expect refuses an ID that is already a session's, whether its chat is in
// any folder's bucket or its transcript in the launch folder's: Follow
// would never see it start.
func TestExpectRefusesAnExistingID(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	e.chat(t, "/elsewhere", id1, metaJSON("/elsewhere", 1, true, false))
	e.transcript(t, e.repo, id2, userLine)
	for _, id := range []string{id1, id2} {
		if _, err := Expect(e.cfg, e.repo, id); !errors.Is(err, ErrSessionExists) {
			t.Errorf("Expect(%s) = %v, want %v", id, err, ErrSessionExists)
		}
	}
	if _, err := Expect(e.cfg, e.repo, id3); err != nil {
		t.Errorf("Expect(%s), a new ID: %v", id3, err)
	}
}

// Latest follows Cursor's rule for --continue in the launch folder.
func TestLatest(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	if _, err := Latest(e.cfg, e.repo); !errors.Is(err, ErrUnknownSession) {
		t.Fatalf("no chats: %v, want %v", err, ErrUnknownSession)
	}
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1000, true, false))
	e.chat(t, e.repo, id2, metaJSON(e.repo, 3000, false, false)) // no conversation
	e.chat(t, e.repo, id3, metaJSON(e.repo, 4000, true, true))   // a subagent
	sub := filepath.Join(e.repo, "sub")
	e.chat(t, sub, id4, metaJSON(sub, 5000, true, false)) // another folder's
	s, err := Latest(e.cfg, e.repo)
	if err != nil || s.ID != id1 || s.Dir != e.repo {
		t.Fatalf("Latest = %+v, %v; want %s", s, err, id1)
	}
	if s, err := Latest(e.cfg, sub); err != nil || s.ID != id4 {
		t.Errorf("Latest in sub = %+v, %v; want %s", s, err, id4)
	}

	// Without a valid meta.json (Cursor would rebuild it from store.db), a
	// chat counts when its transcript exists, at its store.db's time.
	e.chat(t, e.repo, "66666666-6666-4666-8666-666666666666", "")
	e.chat(t, e.repo, "77777777-7777-4777-8777-777777777777", `{"cwd":"x"}`)
	e.transcript(t, e.repo, "77777777-7777-4777-8777-777777777777", userLine)
	db := filepath.Join(e.cfg.ConfigDir, chatsFolder, bucketName(e.repo), "77777777-7777-4777-8777-777777777777", storeFile)
	if err := os.Chtimes(db, time.UnixMilli(2000), time.UnixMilli(2000)); err != nil {
		t.Fatal(err)
	}
	if s, err := Latest(e.cfg, e.repo); err != nil || s.ID != "77777777-7777-4777-8777-777777777777" {
		t.Errorf("Latest = %+v, %v; want the chat without meta.json, newer by its store.db", s, err)
	}
	if _, err := Latest(e.cfg, "/elsewhere"); !errors.Is(err, ErrOutsideCheckout) {
		t.Errorf("outside: %v, want %v", err, ErrOutsideCheckout)
	}
}

// List shows the checkout's sessions with a transcript, newest first — both
// CLI chats and Cursor IDE sessions (a transcript without a chat) — and
// leaves out other checkouts', subagents, chats without a conversation, and
// chats without meta.json outside the root's bucket.
func TestList(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	sub := filepath.Join(e.repo, "sub")
	at := func(path string, sec int64) {
		t.Helper()
		if err := os.Chtimes(path, time.Unix(sec, 0), time.Unix(sec, 0)); err != nil {
			t.Fatal(err)
		}
	}
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1, true, false))
	at(e.transcript(t, e.repo, id1, userLine), 100)
	e.chat(t, sub, id2, metaJSON(sub, 1, true, false))
	at(e.transcript(t, sub, id2, userLine+userLine), 300)
	e.chat(t, sub, id3, metaJSON(sub, 1, true, true)) // a subagent
	e.transcript(t, sub, id3, userLine)
	e.transcript(t, e.repo, id3, userLine)                    // even in root's projects dir, CLI subagent stays excluded
	e.chat(t, e.repo, id4, metaJSON(e.repo, 1, false, false)) // no conversation
	e.transcript(t, e.repo, id4, userLine)
	at(e.transcript(t, e.repo, "55555555-5555-4555-8555-555555555555", userLine), 250) // the IDE's: no chat
	e.chat(t, e.repo+"-other", "66666666-6666-4666-8666-666666666666", metaJSON(e.repo+"-other", 1, true, false))
	e.transcript(t, e.repo+"-other", "66666666-6666-4666-8666-666666666666", userLine)
	e.chat(t, e.repo, "77777777-7777-4777-8777-777777777777", "") // no meta.json, root's bucket
	at(e.transcript(t, e.repo, "77777777-7777-4777-8777-777777777777", userLine), 200)
	e.chat(t, sub, "88888888-8888-4888-8888-888888888888", "") // no meta.json, elsewhere
	e.chat(t, e.repo, "99999999-9999-4999-8999-999999999999", metaJSON(e.repo, 1, true, false))

	got, err := List(e.cfg)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, l := range got {
		ids = append(ids, l.ID)
	}
	want := []string{id2, "55555555-5555-4555-8555-555555555555", "77777777-7777-4777-8777-777777777777", id1}
	if !slices.Equal(ids, want) {
		t.Fatalf("List = %v, want %v", ids, want)
	}
	for _, l := range got {
		if l.ID == id2 && (l.Dir != sub || l.Size != int64(2*len(userLine))) {
			t.Errorf("row %+v, want it in %s with its transcript's size", l, sub)
		}
	}
}

// When projects/<folder>/.workspace-trusted records a workspacePath outside
// this checkout (a folderName collision), the IDE fallback skips that folder
// in both LocateAttach and List; when workspacePath is inside this checkout,
// both LocateAttach and List include it.
func TestWorkspaceTrustedCollision(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	e.transcript(t, e.repo, id1, userLine)
	trusted := filepath.Join(e.cfg.DataDir, projectsFolder, folderName(e.repo), workspaceTrustedFile)
	if err := os.WriteFile(trusted, []byte(`{"workspacePath":"/some/other/repo"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LocateAttach(e.cfg, id1); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("LocateAttach with colliding .workspace-trusted = %v, want %v", err, ErrUnknownSession)
	}
	got, err := List(e.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("List with colliding .workspace-trusted = %+v, want empty", got)
	}

	// Matching workspacePath allows both LocateAttach and List, while Locate
	// (CLI resume) rejects it and points to `entire stream attach`.
	if err := os.WriteFile(trusted, []byte(fmt.Sprintf(`{"workspacePath":%q}`, e.repo)), 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err := LocateAttach(e.cfg, id1); err != nil || s.ID != id1 {
		t.Errorf("LocateAttach with matching .workspace-trusted = %+v, %v; want %s", s, err, id1)
	}
	if _, err := Locate(e.cfg, id1); !errors.Is(err, ErrUnknownSession) || !strings.Contains(err.Error(), "entire stream attach cursor:"+id1) {
		t.Errorf("Locate on IDE session = %v, want ErrUnknownSession pointing to entire stream attach cursor:%s", err, id1)
	}
	got, err = List(e.cfg)
	if err != nil || len(got) != 1 || got[0].ID != id1 {
		t.Errorf("List with matching .workspace-trusted = %+v, %v; want [%s]", got, err, id1)
	}
}
