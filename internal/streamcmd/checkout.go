package streamcmd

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

// gitCheckout is the git checkout the live stream runs in.
type gitCheckout struct {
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
		return out, fmt.Errorf("run git: %w", err)
	}
	return out, nil
}

// resolveCheckout finds the checkout containing cwd and its git common
// directory.
func resolveCheckout(ctx context.Context, cwd string) (*gitCheckout, error) {
	repo, err := gitCmd(ctx, cwd, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, fmt.Errorf("resolve checkout (run inside a git repository): %w", err)
	}
	root := strings.TrimSpace(string(repo))
	common, err := gitCmd(ctx, root, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return nil, fmt.Errorf("resolve git common directory: %w", err)
	}
	gitDir := strings.TrimSpace(string(common))
	if !filepath.IsAbs(root) || !filepath.IsAbs(gitDir) {
		return nil, errors.New("git returned a non-absolute repository path")
	}
	return &gitCheckout{Repo: root, gitDir: gitDir}, nil
}

// lockDir takes the lock file in root; the returned function
// releases it.
func lockDir(root *os.Root) (func() error, error) {
	f, err := root.OpenFile(excludeLock, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("acquire %s (another entire stream may be writing git's info/exclude; remove a stale lock only after it exits): %w", excludeLock, err)
	}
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

func (c *gitCheckout) excluded(ctx context.Context, path string) (bool, error) {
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

// ensureExcluded keeps path (relative to the checkout) out of git: unless
// git already ignores it, it appends comment and rule to the repository's
// local info/exclude.
func (c *gitCheckout) ensureExcluded(ctx context.Context, path, rule, comment string) (err error) {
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
	unlock, err := lockDir(info)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	before, err := localfs.Read(info, "exclude", maxExcludeBytes)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read local git exclusions: %w", err)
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
