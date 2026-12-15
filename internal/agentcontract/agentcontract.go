// Package agentcontract helps the agent packages' contract tests (build tag
// agentcontract): they run the real agent on PATH, in folders whose names
// exercise the agent's folder naming, against a temporary agent home, and
// compare where the agent wrote its session with where the package predicts
// it. The tests catch an agent release that moves its sessions; they are
// run nightly against each agent's latest release (see
// docs/agent-contract-tests.md). This package has no live stream behaviour.
//
// Run is for Unix and Windows; RunTTY, for an agent that needs a terminal
// (Cursor), only for Unix.
package agentcontract

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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
		cs = append(cs, newCheckout(t, name, repoName, sub...))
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

// Plain is Checkouts' first checkout alone ("plain"), for a test that
// needs one checkout, not every path shape.
func Plain(t *testing.T) Checkout {
	t.Helper()
	return newCheckout(t, "plain", "repo")
}

// newCheckout is a new git checkout named repoName in a temporary folder,
// launched in its folder sub (the checkout itself when none).
func newCheckout(t *testing.T, name, repoName string, sub ...string) Checkout {
	t.Helper()
	repo := filepath.Join(realTempDir(t), repoName)
	dir := filepath.Join(append([]string{repo}, sub...)...)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	gitInit(t, repo)
	return Checkout{Name: name, Repo: repo, Dir: dir, Cwd: dir}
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
// it. Claude and Pi run with no login or a dummy API key, even when a real
// one is in the environment: the tests need only the session written, not
// a model call. (Droid, since 1.28, checks its key first: its test needs a
// real one.)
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

func withPWD(env []string, dir string) []string {
	return append(slices.DeleteFunc(slices.Clone(env), func(e string) bool { return strings.HasPrefix(e, "PWD=") }), "PWD="+dir)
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
