package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/codex/codextest"
)

const (
	threadD = "01a17007-0000-7000-8000-00000000000d"
	threadE = "01a17007-0000-7000-8000-00000000000e"
	threadF = "01a17007-0000-7000-8000-00000000000f"
)

// reports collects Config.Report lines.
type reports struct {
	mu    sync.Mutex
	lines []string
}

func (r *reports) report(s string) { r.mu.Lock(); r.lines = append(r.lines, s); r.mu.Unlock() }

func (r *reports) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.lines)
}

// setup is a fake daemon, a fake codex naming it as running, a checkout,
// and a Config for them.
func setup(t *testing.T) (*codextest.Daemon, Config, *reports) {
	t.Helper()
	d := codextest.New(t)
	bin, _ := fakeCodex(t, d.Socket(), true, 0)
	r := &reports{}
	repo := t.TempDir()
	return d, Config{Repo: repo, CodexBin: bin, Report: r.report}, r
}

// userThread is a new session's thread as thread/started announces it.
func userThread(id, cwd string, created int64) codextest.Thread {
	return codextest.Thread{
		ID: id, CWD: cwd, CreatedAt: created, UpdatedAt: created, Model: testModel,
		Source: json.RawMessage(`"vscode"`), ThreadSource: userSource,
	}
}

func started(th codextest.Thread) map[string]any { return map[string]any{"thread": th} }

// expect is Expect on the checkout root, closed at cleanup.
func expect(t *testing.T, cfg Config) Session {
	t.Helper()
	s, err := Expect(t.Context(), cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

// quick is the discovery timing for tests.
var quick = discoverTiming{window: 150 * time.Millisecond, poll: 20 * time.Millisecond}

func TestExpect(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	d.SetLoaded(threadA)
	s := expect(t, cfg)
	if s.ID != "" || s.Dir != cfg.Repo || s.socket != d.Socket() || s.conn == nil || !s.snapshot[threadA] || s.launchedAt.IsZero() {
		t.Fatalf("session = %+v", s)
	}
	// A thread/started sent before anything reads the connection is queued.
	now := time.Now().Unix()
	d.Broadcast(methodThreadStarted, started(userThread(threadB, cfg.Repo, now)))
	got := waitNotifications(t, s.conn, 1)
	if got[0].Method != methodThreadStarted || !strings.Contains(string(got[0].Params), threadB) {
		t.Fatalf("queued = %+v", got)
	}

	if _, err := Expect(t.Context(), cfg, t.TempDir()); !errors.Is(err, ErrOutsideCheckout) {
		t.Fatalf("outside the checkout: %v", err)
	}
	noCodex := cfg
	noCodex.CodexBin = filepath.Join(t.TempDir(), "codex")
	if _, err := Expect(t.Context(), noCodex, cfg.Repo); !errors.Is(err, ErrNoCodex) {
		t.Fatalf("no codex: %v", err)
	}
}

// Discovery picks the session's thread and ignores the title thread (Task
// 0), threads loaded before launch, other folders, subagents and threads
// created before launch.
func TestDiscoverPicksTheUserThread(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	sub := filepath.Join(cfg.Repo, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	d.SetLoaded(threadA)
	s := expect(t, cfg)
	now := s.launchedAt.Unix()

	title := userThread(threadB, cfg.Repo, now)
	title.Ephemeral, title.ThreadSource = true, "thread_title"
	child := userThread(threadC, cfg.Repo, now)
	child.Source, child.ParentThreadID = json.RawMessage(`{"subAgent":{"thread_spawn":{}}}`), threadF
	for _, th := range []codextest.Thread{
		title,
		userThread(threadA, cfg.Repo, now), // loaded before launch
		userThread(threadD, sub, now),      // another folder
		child,
		userThread(threadE, cfg.Repo, now-5), // created before launch
		userThread(threadF, cfg.Repo, now),   // the session
	} {
		d.Broadcast(methodThreadStarted, started(th))
	}
	th, _, err := discoverWith(t.Context(), cfg, &s, nil, quick)
	if err != nil {
		t.Fatal(err)
	}
	if th.ID != threadF {
		t.Fatalf("discovered %s, want %s", th.ID, threadF)
	}
}

// Without a thread/started, the loaded-list poll finds the thread once it
// can be read; thread/read gives threadSource "user" (Task 0's capture), and
// a null one is accepted too.
func TestDiscoverByLoadedPoll(t *testing.T) {
	t.Parallel()
	for _, source := range []string{userSource, ""} {
		t.Run("threadSource "+source, func(t *testing.T) {
			t.Parallel()
			d, cfg, _ := setup(t)
			d.SetLoaded(threadA)
			s := expect(t, cfg)
			th := userThread(threadB, cfg.Repo, s.launchedAt.Unix())
			th.ThreadSource = source
			d.SetThread(th)
			d.SetReadable(threadB, false)
			d.SetLoaded(threadA, threadB)
			go func() {
				time.Sleep(100 * time.Millisecond)
				d.SetReadable(threadB, true)
			}()
			got, _, err := discoverWith(t.Context(), cfg, &s, nil, quick)
			if err != nil || got.ID != threadB {
				t.Fatalf("discovered %+v, %v", got, err)
			}
			for _, r := range requests(d, "thread/read") {
				if strings.Contains(string(r.Params), threadA) {
					t.Fatal("read a thread loaded before launch")
				}
			}
		})
	}
}

func TestDiscoverAmbiguous(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := expect(t, cfg)
	now := s.launchedAt.Unix()
	d.Broadcast(methodThreadStarted, started(userThread(threadB, cfg.Repo, now)))
	d.Broadcast(methodThreadStarted, started(userThread(threadC, cfg.Repo, now)))
	_, _, err := discoverWith(t.Context(), cfg, &s, nil, quick)
	if !errors.Is(err, ErrAmbiguous) || !strings.Contains(err.Error(), threadB) || !strings.Contains(err.Error(), threadC) {
		t.Fatalf("err = %v, want ErrAmbiguous naming both", err)
	}
}

// A candidate after the choice (the TUI's /new) is reported once, not
// followed.
func TestDiscoverReportsLaterThreads(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := expect(t, cfg)
	now := s.launchedAt.Unix()
	d.Broadcast(methodThreadStarted, started(userThread(threadB, cfg.Repo, now)))
	th, disc, err := discoverWith(t.Context(), cfg, &s, nil, quick)
	if err != nil || th.ID != threadB {
		t.Fatalf("discovered %+v, %v", th, err)
	}
	later := Thread{ID: threadC, CWD: cfg.Repo, CreatedAt: now, ThreadSource: userSource, Source: json.RawMessage(`"vscode"`)}
	disc.consider(later, time.Now())
	disc.consider(later, time.Now())
	disc.consider(Thread{ID: threadB, CWD: cfg.Repo, CreatedAt: now, ThreadSource: userSource}, time.Now())
	var about []string
	for _, line := range r.all() {
		if strings.Contains(line, threadC) {
			about = append(about, line)
		}
	}
	if len(about) != 1 {
		t.Fatalf("reports about the later thread: %q", r.all())
	}
}

func TestDiscoverStops(t *testing.T) {
	t.Parallel()
	_, cfg, _ := setup(t)
	s := expect(t, cfg)
	end := make(chan struct{})
	close(end)
	if _, _, err := discoverWith(t.Context(), cfg, &s, end, quick); !errors.Is(err, errEnded) {
		t.Fatalf("end: %v", err)
	}
	s2 := expect(t, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := discoverWith(ctx, cfg, &s2, nil, quick); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled discovery: %v", err)
	}
}

func TestLocate(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	sub := filepath.Join(cfg.Repo, "sub")
	d.SetThread(userThread(threadA, sub, 100))
	d.SetThread(userThread(threadB, t.TempDir(), 100))

	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != threadA || s.CWD != sub || s.Dir != sub || s.Model != testModel || s.socket != d.Socket() || s.conn != nil {
		t.Fatalf("session = %+v", s)
	}
	if _, err := Locate(t.Context(), cfg, threadB, false); !errors.Is(err, ErrOutsideCheckout) {
		t.Fatalf("outside: %v", err)
	}
	if _, err := Locate(t.Context(), cfg, threadC, false); !errors.Is(err, ErrUnknownSession) ||
		!strings.Contains(err.Error(), "has no session "+threadC) {
		t.Fatalf("unknown: %v", err)
	}
	n := len(d.Requests())
	if _, err := Locate(t.Context(), cfg, "../x", false); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("invalid: %v", err)
	}
	if len(d.Requests()) != n {
		t.Fatal("an invalid ID reached the daemon")
	}
}

func TestLoaded(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := Loaded(t.Context(), s); err != nil || ok {
		t.Fatalf("Loaded before = %v, %v", ok, err)
	}
	d.SetLoaded(threadB, threadA)
	if ok, err := Loaded(t.Context(), s); err != nil || !ok {
		t.Fatalf("Loaded after = %v, %v", ok, err)
	}
}

// listed is a thread as thread/list gives it: threadSource null.
func listed(id, cwd string, updated int64) codextest.Thread {
	return codextest.Thread{ID: id, CWD: cwd, CreatedAt: updated, UpdatedAt: updated, Name: "n-" + id[len(id)-1:],
		Source: json.RawMessage(`"vscode"`)}
}

func TestListAndLatest(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	sub := filepath.Join(cfg.Repo, "sub")
	eph := listed(threadE, cfg.Repo, 60)
	eph.Ephemeral = true
	child := listed(threadF, cfg.Repo, 70)
	child.ParentThreadID = threadA
	d.SetThreads(
		listed(threadA, cfg.Repo, 10),
		listed(threadB, sub, 30),
		listed(threadC, t.TempDir(), 40), // outside the checkout
		listed(threadD, cfg.Repo, 20),
		eph, child,
	)
	got, err := List(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, l := range got {
		ids = append(ids, l.ID)
	}
	if want := []string{threadB, threadD, threadA}; !slices.Equal(ids, want) {
		t.Fatalf("List = %v, want %v", ids, want)
	}
	if got[0].Dir != sub || got[0].Name != "n-b" || !got[0].Updated.Equal(time.Unix(30, 0)) {
		t.Fatalf("listed = %+v", got[0])
	}

	l, err := Latest(t.Context(), cfg, cfg.Repo)
	if err != nil || l.ID != threadD {
		t.Fatalf("Latest = %+v, %v; want %s", l, err, threadD)
	}
	if _, err := Latest(t.Context(), cfg, filepath.Join(cfg.Repo, "empty")); !errors.Is(err, ErrUnknownSession) {
		t.Fatalf("Latest of a folder without sessions: %v", err)
	}
	if _, err := Latest(t.Context(), cfg, t.TempDir()); !errors.Is(err, ErrOutsideCheckout) {
		t.Fatalf("Latest outside: %v", err)
	}
}

func TestListWithoutDaemon(t *testing.T) {
	t.Parallel()
	bin, calls := fakeCodex(t, "/nowhere.sock", false, 1)
	cfg := Config{Repo: t.TempDir(), CodexBin: bin}
	if _, err := List(t.Context(), cfg); !errors.Is(err, ErrDaemonNotRunning) {
		t.Fatalf("List: %v", err)
	}
	if strings.Contains(callLog(t, calls), "start") {
		t.Fatal("List started the daemon")
	}
	cfg.CodexBin = filepath.Join(t.TempDir(), "codex")
	if _, err := List(t.Context(), cfg); !errors.Is(err, ErrNoCodex) {
		t.Fatalf("List without codex: %v", err)
	}
}

// A second thread queued while a slow poll runs is judged on its arrival:
// the window is not taken to have passed.
func TestDiscoverSecondDuringSlowPoll(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := expect(t, cfg)
	now := s.launchedAt.Unix()
	var once sync.Once
	d.OnRequest("thread/loaded/list", func(json.RawMessage) []codextest.Notification {
		once.Do(func() {
			d.Broadcast(methodThreadStarted, started(userThread(threadC, cfg.Repo, now)))
			time.Sleep(3 * quick.window)
		})
		return nil
	})
	d.Broadcast(methodThreadStarted, started(userThread(threadB, cfg.Repo, now)))
	_, _, err := discoverWith(t.Context(), cfg, &s, nil, quick)
	if !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("err = %v, want ErrAmbiguous", err)
	}
}

// A thread created in the second before launch is not the session's; one
// created in launch's second is.
func TestDiscoverCreatedAtBoundary(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := expect(t, cfg)
	now := s.launchedAt.Unix()
	d.Broadcast(methodThreadStarted, started(userThread(threadB, cfg.Repo, now-1)))
	d.Broadcast(methodThreadStarted, started(userThread(threadC, cfg.Repo, now)))
	th, _, err := discoverWith(t.Context(), cfg, &s, nil, quick)
	if err != nil || th.ID != threadC {
		t.Fatalf("discovered %s, %v; want %s", th.ID, err, threadC)
	}
}

func TestDiscoverConnectionLost(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := expect(t, cfg)
	d.DropAll()
	if _, _, err := discoverWith(t.Context(), cfg, &s, nil, quick); err == nil || errors.Is(err, errEnded) {
		t.Fatalf("err = %v", err)
	}
}

// symlinkedCheckout is cfg with Repo replaced by a link to it.
func symlinkedCheckout(t *testing.T, cfg Config) Config {
	t.Helper()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(cfg.Repo, link); err != nil {
		t.Fatal(err)
	}
	cfg.Repo = link
	return cfg
}

// Through a linked checkout, threads (whose cwd the daemon gives resolved)
// are found by discovery and Latest.
func TestSymlinkedCheckout(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	resolved := resolve(cfg.Repo)
	linked := symlinkedCheckout(t, cfg)
	s := expect(t, linked)
	d.Broadcast(methodThreadStarted, started(userThread(threadB, resolved, s.launchedAt.Unix())))
	th, _, err := discoverWith(t.Context(), linked, &s, nil, quick)
	if err != nil || th.ID != threadB {
		t.Fatalf("discovered %s, %v", th.ID, err)
	}
	d.SetThreads(listed(threadC, resolved, 10))
	l, err := Latest(t.Context(), linked, linked.Repo)
	if err != nil || l.ID != threadC {
		t.Fatalf("Latest = %+v, %v", l, err)
	}
	p := params(t, requests(d, "thread/list")[0])
	if cwd, ok := p["cwd"].([]any); !ok || len(cwd) != 2 || cwd[0] != linked.Repo || cwd[1] != resolved {
		t.Fatalf("thread/list cwd = %v", p["cwd"])
	}
	if kinds, ok := p["sourceKinds"].([]any); !ok || len(kinds) != 2 {
		t.Fatalf("Latest's sourceKinds = %v", p["sourceKinds"])
	}
}

// List pages through thread/list: a checkout thread behind two pages of
// other folders' newer threads is listed; past 20 pages, it stops and says
// so.
func TestListPages(t *testing.T) {
	t.Parallel()
	for name, others := range map[string]int{"page 3": 2*listLimit + 5, "past the bound": maxListPages * listLimit} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d, cfg, r := setup(t)
			elsewhere := t.TempDir()
			threads := []codextest.Thread{listed(threadA, cfg.Repo, 1)}
			for i := range others {
				threads = append(threads, listed(fmt.Sprintf("01a17007-0000-7000-8000-%012d", i+100), elsewhere, int64(1000+i)))
			}
			d.SetThreads(threads...)
			got, err := List(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			pages := len(requests(d, "thread/list"))
			if others < maxListPages*listLimit {
				if len(got) != 1 || got[0].ID != threadA || pages != 3 {
					t.Fatalf("listed %v in %d pages, want %s in 3", got, pages, threadA)
				}
				return
			}
			if len(got) != 0 || pages != maxListPages || len(r.all()) != 1 || !strings.Contains(r.all()[0], "4000 threads") {
				t.Fatalf("listed %v in %d pages, reports %q", got, pages, r.all())
			}
		})
	}
}
