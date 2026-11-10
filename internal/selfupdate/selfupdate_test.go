package selfupdate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	release   = "0.3.0"
	entireAbs = "/opt/bin/entire"
)

// fake is an updater on a temporary cache directory whose starts are
// recorded instead of run.
type fake struct {
	updater

	cache   string
	started []*exec.Cmd
}

func newFake(t *testing.T) *fake {
	t.Helper()
	f := &fake{cache: t.TempDir()}
	f.updater = updater{
		cacheDir: func() (string, error) { return f.cache, nil },
		lookPath: func(string) (string, error) { return entireAbs, nil },
		start: func(cmd *exec.Cmd) error {
			f.started = append(f.started, cmd)
			return nil
		},
	}
	return f
}

func (f *fake) run(t *testing.T, release string) string {
	t.Helper()
	var errout strings.Builder
	f.updater.run(t.Context(), release, &errout)
	return errout.String()
}

func TestStartsUpgradeDetached(t *testing.T) {
	t.Parallel()
	f := newFake(t)
	f.run(t, release)
	if len(f.started) != 1 {
		t.Fatalf("started %d upgrades, want 1", len(f.started))
	}
	cmd := f.started[0]
	if want := []string{entireAbs, "plugin", "upgrade", "stream"}; !slices.Equal(cmd.Args, want) {
		t.Errorf("args = %q, want %q", cmd.Args, want)
	}
	if cmd.Path != entireAbs {
		t.Errorf("path = %q", cmd.Path)
	}
	for _, kv := range []string{"ENTIRE_NO_AUTO_UPDATE=1", "GIT_TERMINAL_PROMPT=0"} {
		if !slices.Contains(cmd.Env, kv) {
			t.Errorf("env lacks %s", kv)
		}
	}
	checkDetached(t, cmd.SysProcAttr)
	if cmd.Stdin != nil {
		t.Error("upgrade has stdin")
	}
	out, ok := cmd.Stdout.(*os.File)
	if !ok || out.Name() != filepath.Join(f.cache, stateDirName, logName) || cmd.Stderr != cmd.Stdout {
		t.Errorf("stdout/stderr = %v/%v, want the log in the cache", cmd.Stdout, cmd.Stderr)
	}
	if runtime.GOOS != "windows" { // Windows has no Unix permission bits
		fi, err := os.Stat(filepath.Join(f.cache, stateDirName))
		if err != nil || fi.Mode().Perm() != 0o700 {
			t.Errorf("state dir: %v, mode %v; want 0700", err, fi.Mode().Perm())
		}
	}
}

// age moves the last attempt d into the past.
func (f *fake) age(t *testing.T, d time.Duration) {
	t.Helper()
	stamp := filepath.Join(f.cache, stateDirName, stampName)
	fi, err := os.Stat(stamp)
	if err != nil {
		t.Fatal(err)
	}
	at := fi.ModTime().Add(-d)
	if err := os.Chtimes(stamp, at, at); err != nil {
		t.Fatal(err)
	}
}

func TestThrottlesToOncePerHour(t *testing.T) {
	t.Parallel()
	f := newFake(t)
	f.run(t, release)
	f.age(t, 59*time.Minute)
	f.run(t, release)
	if len(f.started) != 1 {
		t.Fatalf("within the hour: started %d upgrades, want 1", len(f.started))
	}
	f.age(t, time.Minute)
	f.run(t, release)
	if len(f.started) != 2 {
		t.Fatalf("after the hour: started %d upgrades, want 2", len(f.started))
	}
}

// A failed start is not retried before the hour: the stamp is written
// before the upgrade starts.
func TestFailedStartWaitsForTheHour(t *testing.T) {
	t.Parallel()
	f := newFake(t)
	f.start = func(cmd *exec.Cmd) error {
		f.started = append(f.started, cmd)
		return errors.New("no fork")
	}
	f.run(t, release)
	f.run(t, release)
	if len(f.started) != 1 {
		t.Fatalf("started %d upgrades, want 1", len(f.started))
	}
	log, err := os.ReadFile(filepath.Join(f.cache, stateDirName, logName))
	if err != nil || !strings.Contains(string(log), "no fork") {
		t.Errorf("log = %q, %v; want the start error", log, err)
	}
}

func TestSkips(t *testing.T) {
	t.Parallel()
	for name, setup := range map[string]func(*fake) string{
		"dev build": func(*fake) string { return "" },
		"no entire": func(f *fake) string {
			f.lookPath = func(string) (string, error) { return "", exec.ErrNotFound }
			return release
		},
		"no cache dir": func(f *fake) string {
			f.cacheDir = func() (string, error) { return "", errors.New("no home") }
			return release
		},
		"cache is a file": func(f *fake) string {
			if err := os.WriteFile(filepath.Join(f.cache, stateDirName), nil, 0o600); err != nil {
				panic(err)
			}
			return release
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFake(t)
			rel := setup(f)
			f.run(t, rel)
			if len(f.started) != 0 {
				t.Errorf("started %d upgrades, want none", len(f.started))
			}
		})
	}
}

func TestNotesNewRelease(t *testing.T) {
	t.Parallel()
	f := newFake(t)
	if got := f.run(t, "0.2.0"); got != "" {
		t.Errorf("first run ever printed %q", got)
	}
	if got := f.run(t, "0.2.0"); got != "" {
		t.Errorf("same release printed %q", got)
	}
	if got, want := f.run(t, "0.3.0"), "entire-stream updated 0.2.0 → 0.3.0\n"; got != want {
		t.Errorf("new release printed %q, want %q", got, want)
	}
	if got := f.run(t, "0.3.0"); got != "" {
		t.Errorf("second run of the new release printed %q", got)
	}
}

// fakeEntireEnv makes this test binary act as `entire`: TestRealUpgrade
// puts a copy of it on PATH under that name, and the variable names the file
// it creates when done.
const fakeEntireEnv = "SELFUPDATE_TEST_FAKE_ENTIRE_DONE"

func TestMain(m *testing.M) {
	if done := os.Getenv(fakeEntireEnv); done != "" {
		fakeEntire(done)
		return
	}
	os.Exit(m.Run())
}

// fakeEntire is `entire` for TestRealUpgrade: it outlives the run that
// started it, reports what it was given and then marks itself done.
func fakeEntire(done string) {
	time.Sleep(300 * time.Millisecond)
	fmt.Printf("args: %s\n", strings.Join(os.Args[1:], " "))
	fmt.Printf("env: %s %s\n", os.Getenv("ENTIRE_NO_AUTO_UPDATE"), os.Getenv("GIT_TERMINAL_PROMPT"))
	if err := os.WriteFile(done, nil, 0o600); err != nil {
		os.Exit(1)
	}
}

// TestRealUpgrade starts a fake entire on PATH for real, as a run does: it
// gets the arguments and environment, writes to the log and finishes after
// the run's context is cancelled.
func TestRealUpgrade(t *testing.T) {
	bin := t.TempDir()
	cache := t.TempDir()
	done := filepath.Join(t.TempDir(), "done")
	name := "entire"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	copyExecutable(t, filepath.Join(bin, name))
	t.Setenv("PATH", bin)
	t.Setenv(fakeEntireEnv, done)
	t.Setenv("XDG_CACHE_HOME", cache) // os.UserCacheDir on linux,
	t.Setenv("HOME", cache)           // darwin (~/Library/Caches)
	t.Setenv("LocalAppData", cache)   // and windows

	ctx, cancel := context.WithCancel(t.Context())
	Start(ctx, release, io.Discard)
	cancel()

	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(done); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fake entire never finished")
		}
		time.Sleep(20 * time.Millisecond)
	}
	dir, err := os.UserCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.ReadFile(filepath.Join(dir, stateDirName, logName))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"args: plugin upgrade stream", "env: 1 0"} {
		if !strings.Contains(string(log), want) {
			t.Errorf("log = %q, want %q", log, want)
		}
	}
}

// copyExecutable copies this test binary to dst.
func copyExecutable(t *testing.T, dst string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, data, 0o700); err != nil {
		t.Fatal(err)
	}
}
