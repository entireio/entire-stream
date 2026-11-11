//go:build unix

// Package agentcontract helps the agent packages' contract tests (build tag
// agentcontract): they run the real agent on PATH, in folders whose names
// exercise the agent's folder naming, against a temporary agent home, and
// compare where the agent wrote its session with where the package predicts
// it. The tests catch an agent release that moves its sessions; they are
// run nightly against each agent's latest release (see
// docs/agent-contract-tests.md). This package has no live stream behaviour.
package agentcontract

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// runTimeout bounds one agent run.
const runTimeout = 3 * time.Minute

// Checkout is a git checkout an agent is launched in.
type Checkout struct {
	// Name says what the case exercises, for subtest names.
	Name string
	// Repo is the checkout root as git reports it (links resolved), as the
	// stream command configures it.
	Repo string
	// Dir is the folder the stream command launches the agent in and
	// predicts the session's place from: inside Repo, links resolved.
	Dir string
	// Cwd is the folder the agent process starts in, $PWD included: Dir, or
	// a symbolic link to it (the user cd'd through a link).
	Cwd string
	// Long is set for the long case: a launch path whose folder name, in
	// an agent's encoding, is over the file system's 255-byte limit unless
	// the agent shortens it (Claude does; Pi and Droid fail to start).
	Long bool
}

// Checkouts makes one checkout per case, each in its own temporary folder:
//
//   - plain: a plain name;
//   - punctuation: dots, an underscore, a space and parentheses, which
//     each agent encodes differently;
//   - unicode: a non-ASCII letter and an emoji (outside the BMP: two UTF-16
//     code units);
//   - subfolder: launched in a folder inside the checkout;
//   - long: a launch path of over 200 characters (Claude cuts long store
//     names and appends a hash);
//   - symlink: launched through a symbolic link to the checkout.
func Checkouts(t *testing.T) []Checkout {
	t.Helper()
	var cs []Checkout
	add := func(name, repoName string, sub ...string) {
		repo := filepath.Join(realTempDir(t), repoName)
		dir := filepath.Join(append([]string{repo}, sub...)...)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		gitInit(t, repo)
		cs = append(cs, Checkout{Name: name, Repo: repo, Dir: dir, Cwd: dir})
	}
	add("plain", "repo")
	add("punctuation", "my.repo_v2 (x)")
	add("unicode", "répo-😀")
	add("subfolder", "repo", "pkg", "sub")
	add("long", "repo", strings.Repeat("deep-folder-name-", 13))
	cs[len(cs)-1].Long = true

	add("symlink", "repo")
	link := filepath.Join(realTempDir(t), "linked")
	if err := os.Symlink(cs[len(cs)-1].Repo, link); err != nil {
		t.Fatal(err)
	}
	cs[len(cs)-1].Cwd = link
	return cs
}

// realTempDir is a new temporary folder, its links resolved (macOS's is
// below /var, a link to /private/var).
func realTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func gitInit(t *testing.T, dir string) {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput()
	if err != nil {
		t.Fatalf("git init %s: %v\n%s", dir, err, out)
	}
}

// Home is a new temporary agent home, its links resolved.
func Home(t *testing.T) string {
	t.Helper()
	return realTempDir(t)
}

// Require skips the test when the agent's command isn't on PATH, and
// returns its version for failure messages.
func Require(t *testing.T, command string) string {
	t.Helper()
	if _, err := exec.LookPath(command); err != nil {
		t.Skipf("%s is not on PATH", command)
	}
	out, err := exec.CommandContext(t.Context(), command, "--version").CombinedOutput()
	if err != nil {
		return "unknown version"
	}
	return command + " " + strings.TrimSpace(firstLine(string(out)))
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// Env is the environment to run an agent with: this process's, with each
// NAME=value of set replacing that variable, and each bare NAME removing
// it. Claude, Pi and Droid run with no login or a dummy API key, even when
// a real one is in the environment: the tests need only the session
// written, not a model call.
func Env(set ...string) []string {
	env := os.Environ()
	for _, kv := range set {
		name, _, _ := strings.Cut(kv, "=")
		env = slices.DeleteFunc(env, func(e string) bool { return strings.HasPrefix(e, name+"=") })
		if strings.Contains(kv, "=") {
			env = append(env, kv)
		}
	}
	return env
}

// Run runs an agent once in c.Cwd and waits for it to exit. The agent's
// exit status is ignored: with a dummy API key the request fails, after
// the session is written. Its output is logged.
//
// The agent runs in its own process group, which the run timeout kills
// whole, and which is killed once the agent exits: a helper it started
// (a node worker, an MCP server) neither outlives the test nor, holding
// the output pipe, keeps Run waiting.
func Run(t *testing.T, c Checkout, env []string, command string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), runTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command, args...)
	cmd.Dir, cmd.Env = c.Cwd, withPWD(env, c.Cwd)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	if cmd.Process != nil {
		// What the agent left running, if anything.
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !exited(err) {
			t.Errorf("stop %s's group %d: %v", command, cmd.Process.Pid, err)
		}
	}
	t.Logf("%s %s (in %s): %v\n%s", command, strings.Join(args, " "), c.Cwd, err, tail(out))
	if ctx.Err() != nil {
		t.Fatalf("%s did not exit within %v", command, runTimeout)
	}
}

// RunTTY runs an interactive agent in a pseudo-terminal (script(1)) in
// c.Cwd until done reports true, then stops it. It fails the test when done
// isn't true within the run timeout.
//
// script starts the agent in a new session, so the agent is in its own
// process group, not script's: RunTTY finds it (script's child), stops that
// group (SIGTERM, then SIGKILL) and waits until it is gone before
// returning, so nothing writes into the test's temporary folders during
// their cleanup. A process the agent moves to yet another group is not
// tracked.
func RunTTY(t *testing.T, c Checkout, env []string, done func() bool, command string, args ...string) {
	t.Helper()
	var cmd *exec.Cmd
	if runtime.GOOS == "darwin" {
		cmd = exec.CommandContext(t.Context(), "script", append([]string{"-q", "/dev/null", command}, args...)...)
	} else { // util-linux
		cmd = exec.CommandContext(t.Context(), "script", "-qfec", shellQuote(append([]string{command}, args...)), "/dev/null")
	}
	cmd.Dir, cmd.Env = c.Cwd, withPWD(env, c.Cwd)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Only when the test itself ends: the run timeout below stops the agent
	// first, as script's death would leave it running.
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second // the terminal's output copy, if something still holds it
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", command, err)
	}
	agent := 0 // the agent's process (and group) ID, once seen
	deadline := time.Now().Add(runTimeout)
	ok := false
	for time.Now().Before(deadline) {
		if agent == 0 {
			agent = child(t, cmd.Process.Pid)
		}
		if ok = done(); ok {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if ok {
		time.Sleep(time.Second) // let it finish the write done saw begin
	}
	if agent == 0 { // done, or the deadline, came before a poll saw it
		agent = child(t, cmd.Process.Pid)
	}
	if agent != 0 {
		stopGroup(t, agent, command)
	}
	// script is this test's child: once killed it stays a zombie, which on
	// Linux still counts in its group, until Wait reaps it. So kill, then
	// Wait, rather than polling the group as for the agent.
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !exited(err) {
		t.Errorf("stop script (group %d): %v", cmd.Process.Pid, err)
	}
	waitErr := cmd.Wait() // stopped: an error is expected
	t.Logf("%s %s (in %s, terminal, process group %d): %v\n%s", command, strings.Join(args, " "), c.Cwd, agent, waitErr, tail(out.Bytes()))
	if !ok {
		t.Fatalf("%s did not write its session within %v", command, runTimeout)
	}
}

// child is the process ID of pid's child (pgrep -P), or 0 while it has none.
func child(t *testing.T, pid int) int {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "pgrep", "-P", strconv.Itoa(pid)).Output()
	if err != nil { // exit status 1: no child yet
		return 0
	}
	n, err := strconv.Atoi(firstLine(strings.TrimSpace(string(out))))
	if err != nil {
		return 0
	}
	return n
}

// exited reports whether a signal to a process group failed because the
// group is gone: ESRCH, or EPERM, which macOS returns when only an exited,
// not yet reaped process is left in it (every process here is this user's,
// so EPERM never means another user's group).
func exited(err error) bool {
	return errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.EPERM)
}

// stopGroup stops process group pgid: SIGTERM, then SIGKILL if it is still
// there after a few seconds. It fails the test if the group outlives that.
func stopGroup(t *testing.T, pgid int, what string) {
	t.Helper()
	gone := func(wait time.Duration) bool {
		for end := time.Now().Add(wait); ; time.Sleep(100 * time.Millisecond) {
			if exited(syscall.Kill(-pgid, 0)) {
				return true
			}
			if time.Now().After(end) {
				return false
			}
		}
	}
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL} {
		if err := syscall.Kill(-pgid, sig); exited(err) {
			return
		} else if err != nil {
			t.Errorf("stop %s (group %d): %v", what, pgid, err)
			return
		}
		if gone(3 * time.Second) {
			return
		}
	}
	t.Errorf("%s (group %d) is still running after SIGKILL", what, pgid)
}

func withPWD(env []string, dir string) []string {
	return append(slices.DeleteFunc(slices.Clone(env), func(e string) bool { return strings.HasPrefix(e, "PWD=") }), "PWD="+dir)
}

func shellQuote(args []string) string {
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return strings.Join(q, " ")
}

func tail(out []byte) string {
	const n = 2000
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return string(out)
}

// Snapshot lists the regular files below root, as paths relative to it. A
// missing root has none.
func Snapshot(t *testing.T, root string) map[string]bool {
	t.Helper()
	files := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.Type().IsRegular() {
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return fmt.Errorf("snapshot %s: %w", root, err)
			}
			files[rel] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// Added is the files of after not in before whose name ends in suffix, as
// absolute paths below root, sorted.
func Added(root string, before, after map[string]bool, suffix string) []string {
	var added []string
	for f := range after {
		if !before[f] && strings.HasSuffix(f, suffix) {
			added = append(added, filepath.Join(root, f))
		}
	}
	slices.Sort(added)
	return added
}

// NewUUID is a random (version 4) UUID, in lower case, as a session ID.
func NewUUID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// Exists reports whether path is a regular file with content.
func Exists(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode().IsRegular() && info.Size() > 0
}
