package agentrun

// The checkout as git resolves it, and keeping the live stream's state out
// of git.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

const (
	maxExcludeBytes = 1 << 20
	// excludeLock serializes writes to info/exclude. Its name is kept from
	// the earlier prototype, so a checkout that still has a build of it never
	// interleaves the two.
	excludeLock = ".entire-stream-hooks.lock"
)

// Checkout is the git checkout the live stream runs in.
type Checkout struct {
	// Repo is the checkout's root, as git resolves it.
	Repo   string
	gitDir string // git's common directory, for info/exclude
}

// gitCmd runs git on dir, ignoring git's repository environment variables
// (-C selects the checkout, whatever the environment says).
func gitCmd(ctx context.Context, dir string, args ...string) ([]byte, error) {
	return gitCmdWithin(ctx, 5*time.Second, dir, args...)
}

// gitCmdWithin is gitCmd, given wait to finish; past it, the error is
// context.DeadlineExceeded.
func gitCmdWithin(ctx context.Context, wait time.Duration, dir string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	argv := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", argv...) //nolint:gosec // fixed executable and internal argument lists; no shell
	for _, e := range os.Environ() {
		key, _, _ := strings.Cut(e, "=")
		switch key {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE":
			continue
		}
		cmd.Env = append(cmd.Env, e)
	}
	out, err := cmd.Output()
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return out, fmt.Errorf("run git: no answer within %v: %w", wait, context.DeadlineExceeded)
	}
	if err != nil {
		return out, fmt.Errorf("run git: %w%s", err, gitStderr(err))
	}
	return out, nil
}

// maxGitStderr bounds how much of git's stderr an error quotes.
const maxGitStderr = 1024

// gitStderr is what git printed to stderr before failing with err, as ": "
// and its text (its last maxGitStderr bytes), or "" when it printed none:
// "exit status 128" alone doesn't say what git refused.
func gitStderr(err error) string {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return ""
	}
	msg := strings.TrimSpace(string(exit.Stderr))
	if len(msg) > maxGitStderr {
		msg = "…" + msg[len(msg)-maxGitStderr:]
	}
	if msg == "" {
		return ""
	}
	return ": " + msg
}

// ResolveCheckout finds the checkout containing cwd and its git common
// directory.
func ResolveCheckout(ctx context.Context, cwd string) (*Checkout, error) {
	repo, err := gitCmd(ctx, cwd, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, fmt.Errorf("resolve checkout (run inside a git repository): %w", err)
	}
	root, err := gitPath(repo)
	if err != nil {
		return nil, err
	}
	common, err := gitCmd(ctx, root, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return nil, fmt.Errorf("resolve git common directory: %w", err)
	}
	gitDir, err := gitPath(common)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(root) || !filepath.IsAbs(gitDir) {
		return nil, errors.New("git returned a non-absolute repository path")
	}
	return &Checkout{Repo: root, gitDir: gitDir}, nil
}

// lockWait bounds how long lockDir waits for another run to release the
// lock: a run holds it only to read and rewrite info/exclude, so a lock
// still there after this is stale (a run killed while holding it).
var lockWait = 10 * time.Second

// lockDir takes the lock file in root, waiting up to lockWait while another
// run holds it (runs started together in a fresh checkout all add the rule
// at once); the returned function releases it.
func lockDir(ctx context.Context, root *os.Root) (func() error, error) {
	deadline := time.Now().Add(lockWait)
	for pause := 5 * time.Millisecond; ; pause = min(2*pause, 100*time.Millisecond) {
		f, err := root.OpenFile(excludeLock, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			if err := f.Close(); err != nil {
				return nil, fmt.Errorf("close lock file: %w", errors.Join(err, root.Remove(excludeLock)))
			}
			return func() error {
				if err := root.Remove(excludeLock); err != nil {
					return fmt.Errorf("remove lock file: %w", err)
				}
				return nil
			}, nil
		}
		if !lockHeld(err) || !time.Now().Before(deadline) {
			return nil, fmt.Errorf("acquire %s (another entire stream may be writing git's info/exclude; remove a stale lock only after it exits): %w", filepath.Join(root.Name(), excludeLock), err)
		}
		t := time.NewTimer(pause)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return nil, fmt.Errorf("acquire %s: %w", excludeLock, ctx.Err())
		}
	}
}

// hasLine reports whether data has a line that is rule, ignoring the
// spaces around it (a CRLF file's carriage return too).
func hasLine(data []byte, rule string) bool {
	for line := range strings.Lines(string(data)) {
		if strings.TrimSpace(line) == rule {
			return true
		}
	}
	return false
}

func (c *Checkout) excluded(ctx context.Context, path string) (bool, error) {
	_, err := gitCmd(ctx, c.Repo, "check-ignore", "--quiet", "--", path)
	if err == nil {
		return true, nil
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false, fmt.Errorf("check local exclusion of %s: %w", path, err)
	}
	return false, nil
}

// ExcludeState keeps the checkout's .entire/tmp/ (StateDir) out of git:
// ExcludeRule goes into git's local info/exclude unless git ignores the
// folder already. StartStreaming does it; an agent command that writes
// there before (OpenCode's output files) calls it first.
func (c *Checkout) ExcludeState(ctx context.Context) error {
	if err := c.ensureExcluded(ctx, StreamsDir+"/session.json", ExcludeRule, "# Live stream state (entire-stream)"); err != nil {
		return fmt.Errorf("keep %s out of git: %w", StateDir, err)
	}
	return nil
}

// ensureExcluded keeps path (relative to the checkout) out of git: unless
// git already ignores it, it appends comment and rule to the repository's
// local info/exclude, under a lock other runs wait for, and only if the
// rule isn't there yet (a run started at the same time may have added it).
func (c *Checkout) ensureExcluded(ctx context.Context, path, rule, comment string) (err error) {
	ignored, err := c.excluded(ctx, path)
	if err != nil || ignored {
		return err
	}
	root, err := os.OpenRoot(c.gitDir)
	if err != nil {
		return fmt.Errorf("open git common directory: %w", err)
	}
	defer root.Close()
	if err := root.Mkdir("info", 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("create git info directory: %w", err)
	}
	info, err := localfs.Child(root, "info")
	if err != nil {
		return fmt.Errorf("open git info directory: %w", err)
	}
	defer info.Close()
	unlock, err := lockDir(ctx, info)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	before, err := localfs.Read(info, "exclude", maxExcludeBytes)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read local git exclusions: %w", err)
	}
	if hasLine(before, rule) {
		// Another run added it after this one's check-ignore.
		return nil
	}
	after := append([]byte(nil), before...)
	if len(after) > 0 && after[len(after)-1] != '\n' {
		after = append(after, '\n')
	}
	after = append(after, []byte("\n"+comment+"\n"+rule+"\n")...)
	if err := localfs.WriteAtomic(info, "exclude", after, 0o600); err != nil {
		return fmt.Errorf("write local git exclusions: %w", err)
	}
	return nil
}

// Tracked lists the files git tracks (its index has) in folder rel of
// checkout repo, relative to the checkout root, slash-separated. A folder
// of the state folder (StateDir) git tracks a file in was committed by
// someone: its files aren't this user's own.
func Tracked(ctx context.Context, repo, rel string) ([]string, error) {
	// :(icase): git matches pathspecs by case even where the file system
	// doesn't (macOS, Windows), so a file committed as .Entire/TMP/... would
	// be missed here yet opened as .entire/tmp/...
	out, err := gitCmd(ctx, repo, "ls-files", "-z", "--full-name", "--", ":(icase)"+rel)
	if err != nil {
		return nil, fmt.Errorf("list the files git tracks in %s: %w", rel, err)
	}
	var files []string
	for name := range strings.SplitSeq(string(out), "\x00") {
		if name != "" {
			files = append(files, name)
		}
	}
	return files, nil
}
