package claudehooks

import (
	"bytes"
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

const maxConfigBytes = 1 << 20

type Project struct{ Repo, gitDir string }

func git(ctx context.Context, dir string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	argv := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", argv...) //nolint:gosec // Fixed executable and internal argument lists; no shell interpolation.
	// -C explicitly selects our checkout, even if invoked from a git hook.
	for _, e := range os.Environ() {
		key, _, _ := strings.Cut(e, "=")
		switch key {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE":
			continue
		}
		cmd.Env = append(cmd.Env, e)
	}
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("run git: %w", err)
	}
	return out, nil
}

func Resolve(ctx context.Context, cwd string) (*Project, error) {
	repo, err := git(ctx, cwd, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, fmt.Errorf("resolve checkout (run inside a git repository): %w", err)
	}
	root := strings.TrimSpace(string(repo))
	common, err := git(ctx, root, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return nil, fmt.Errorf("resolve git common directory: %w", err)
	}
	gitDir := strings.TrimSpace(string(common))
	if !filepath.IsAbs(root) || !filepath.IsAbs(gitDir) {
		return nil, errors.New("git returned a non-absolute repository path")
	}
	return &Project{Repo: root, gitDir: gitDir}, nil
}

func (p *Project) requireUntracked(ctx context.Context, path string) error {
	out, err := git(ctx, p.Repo, "ls-files", "--error-unmatch", "--", path)
	if err == nil || len(out) > 0 {
		return errors.New(path + " is tracked; refusing to change or use it for the local observer")
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return fmt.Errorf("check local settings tracking: %w", err)
	}
	return nil
}

func readSettings(root *os.Root) ([]byte, error) {
	data, err := localfs.Read(root, "settings.local.json", maxConfigBytes)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read local settings: %w", err)
	}
	return data, nil
}

// Installed reports whether the Claude hooks are in place. The Pi extension
// (PiInstalled) is optional: Claude streaming never depends on it.
func (p *Project) Installed(ctx context.Context) (bool, error) {
	if err := p.requireUntracked(ctx, SettingsPath); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(p.Repo)
	if err != nil {
		return false, fmt.Errorf("open checkout: %w", err)
	}
	defer root.Close()
	config, err := localfs.Child(root, ".claude")
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open Claude settings directory: %w", err)
	}
	defer config.Close()
	data, err := readSettings(config)
	if err != nil {
		return false, err
	}
	ok, err := complete(data)
	if err != nil || !ok {
		return ok, err
	}
	return p.excluded(ctx, SettingsPath)
}

// Change installs/removes the Claude hooks, only after explicit user consent
// (which also covers ChangePi). A lock protects against two observer
// installers; a second read detects edits by other tools. Uninstallation
// retains the ignore rule and file: they may hold user settings.
func (p *Project) Change(ctx context.Context, install bool) (changed bool, err error) {
	if err := p.requireUntracked(ctx, SettingsPath); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(p.Repo)
	if err != nil {
		return false, fmt.Errorf("open checkout for hook changes: %w", err)
	}
	defer root.Close()
	config, err := localfs.Child(root, ".claude")
	if errors.Is(err, os.ErrNotExist) {
		if !install {
			return false, nil
		}
		if err := root.Mkdir(".claude", 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return false, fmt.Errorf("create Claude settings directory: %w", err)
		}
		config, err = localfs.Child(root, ".claude")
	}
	if err != nil {
		return false, fmt.Errorf("open Claude settings directory for changes: %w", err)
	}
	defer config.Close()
	unlock, err := lock(config)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	before, err := readSettings(config)
	if err != nil {
		return false, err
	}
	after, err := Merge(before, install)
	if err != nil {
		return false, err
	}
	// Ensure exclusion even when the hooks themselves are already installed.
	if install {
		if err := p.ensureExcluded(ctx, SettingsPath, "/.claude/settings.local.json", "# Local Claude settings (entire-stream)"); err != nil {
			return false, err
		}
	}
	if bytes.Equal(before, after) {
		return false, nil
	}
	current, err := readSettings(config)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(before, current) {
		return false, errors.New("local settings changed during installation; retry")
	}
	if err := localfs.WriteAtomic(config, "settings.local.json", after, 0o600); err != nil {
		return false, fmt.Errorf("write local settings: %w", err)
	}
	return true, nil
}

func lock(root *os.Root) (func() error, error) {
	const name = ".entire-stream-hooks.lock"
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("acquire %s (another installer may be running; remove a stale lock only after it exits): %w", name, err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("close lock file: %w", errors.Join(err, root.Remove(name)))
	}
	return func() error {
		if err := root.Remove(name); err != nil {
			return fmt.Errorf("remove lock file: %w", err)
		}
		return nil
	}, nil
}

func (p *Project) excluded(ctx context.Context, path string) (bool, error) {
	_, err := git(ctx, p.Repo, "check-ignore", "--quiet", "--", path)
	if err == nil {
		return true, nil
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false, fmt.Errorf("check local exclusion of %s: %w", path, err)
	}
	return false, nil
}

// EnsureExcluded keeps path (relative to the checkout) out of git: unless
// git already ignores it, it appends comment and rule to the repository's
// local info/exclude.
func (p *Project) EnsureExcluded(ctx context.Context, path, rule, comment string) error {
	return p.ensureExcluded(ctx, path, rule, comment)
}

func (p *Project) ensureExcluded(ctx context.Context, path, rule, comment string) (err error) {
	ignored, err := p.excluded(ctx, path)
	if err != nil || ignored {
		return err
	}
	root, err := os.OpenRoot(p.gitDir)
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
	unlock, err := lock(info)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	before, err := localfs.Read(info, "exclude", maxConfigBytes)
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
