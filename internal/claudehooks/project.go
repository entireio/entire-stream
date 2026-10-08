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
	cmd := exec.CommandContext(ctx, "git", argv...)
	// -C explicitly selects our checkout, even if invoked from a git hook.
	for _, e := range os.Environ() {
		key, _, _ := strings.Cut(e, "=")
		switch key {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE":
			continue
		}
		cmd.Env = append(cmd.Env, e)
	}
	return cmd.Output()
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

func (p *Project) requireUntracked(ctx context.Context) error {
	out, err := git(ctx, p.Repo, "ls-files", "--error-unmatch", "--", SettingsPath)
	if err == nil || len(out) > 0 {
		return errors.New(".claude/settings.local.json is tracked; refusing to change or use it for local observer hooks")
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
	return data, err
}

func (p *Project) Installed(ctx context.Context) (bool, error) {
	if err := p.requireUntracked(ctx); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(p.Repo)
	if err != nil {
		return false, err
	}
	defer root.Close()
	config, err := localfs.Child(root, ".claude")
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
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
	return p.ignored(ctx)
}

// Change installs/removes hooks only after explicit user consent. A lock protects
// against two observer installers; a second read detects edits by other tools.
// Uninstallation retains the ignore rule and file: they may hold user settings.
func (p *Project) Change(ctx context.Context, install bool) (bool, error) {
	if err := p.requireUntracked(ctx); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(p.Repo)
	if err != nil {
		return false, err
	}
	defer root.Close()
	config, err := localfs.Child(root, ".claude")
	if errors.Is(err, os.ErrNotExist) {
		if !install {
			return false, nil
		}
		if err := root.Mkdir(".claude", 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return false, err
		}
		config, err = localfs.Child(root, ".claude")
	}
	if err != nil {
		return false, err
	}
	defer config.Close()
	unlock, err := lock(config)
	if err != nil {
		return false, err
	}
	defer unlock()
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
		if err := p.ensureIgnored(ctx); err != nil {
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
		return false, err
	}
	return true, nil
}

func lock(root *os.Root) (func(), error) {
	const name = ".entire-stream-hooks.lock"
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("acquire %s (another installer may be running; remove a stale lock only after it exits): %w", name, err)
	}
	if err := f.Close(); err != nil {
		root.Remove(name)
		return nil, err
	}
	return func() { _ = root.Remove(name) }, nil
}

func (p *Project) ignored(ctx context.Context) (bool, error) {
	_, err := git(ctx, p.Repo, "check-ignore", "--quiet", "--", SettingsPath)
	if err == nil {
		return true, nil
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false, fmt.Errorf("check local settings exclusion: %w", err)
	}
	return false, nil
}

func (p *Project) ensureIgnored(ctx context.Context) error {
	ignored, err := p.ignored(ctx)
	if err != nil || ignored {
		return err
	}
	root, err := os.OpenRoot(p.gitDir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Mkdir("info", 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := localfs.Child(root, "info")
	if err != nil {
		return err
	}
	defer info.Close()
	unlock, err := lock(info)
	if err != nil {
		return err
	}
	defer unlock()
	before, err := localfs.Read(info, "exclude", maxConfigBytes)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	after := append([]byte(nil), before...)
	if len(after) > 0 && after[len(after)-1] != '\n' {
		after = append(after, '\n')
	}
	after = append(after, []byte("\n# Local Claude settings (entire-stream)\n/.claude/settings.local.json\n")...)
	return localfs.WriteAtomic(info, "exclude", after, 0o600)
}
