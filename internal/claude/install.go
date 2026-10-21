package claude

// The local hook installer: which hooks the live stream needs in Claude's
// local, uncommitted settings, and keeping them (and the live stream's own
// state) out of git. Copied from the ACP prototype's installer rather than
// imported, so the two never depend on each other: both may add their own
// entries to the same settings.local.json, and each removes only its own
// exact command. They share the lock file's name, so they never write the
// file at the same time.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

// SettingsPath is where the hooks go, relative to the checkout: Claude's
// local settings, never committed.
const SettingsPath = ".claude/settings.local.json"

// HookCommand is the command each installed hook runs: the `entire live hook`
// callback, which calls HandleHook.
const HookCommand = "entire live hook"

// hookTimeout is each hook's timeout in seconds: HandleHook returns within
// forwardTimeout.
const hookTimeout = 2

// hookEvents are the Claude hook events installed.
var hookEvents = []string{hookSessionStart, hookUserPromptSubmit, hookStop, hookStopFailure, hookSessionEnd, hookSubagentStart, hookSubagentStop}

const (
	maxSettingsBytes = 1 << 20
	settingsFile     = "settings.local.json"
	// installLock is the ACP prototype installer's lock name too: the two
	// installers exclude each other on the same files.
	installLock = ".entire-stream-hooks.lock"
)

// Checkout is a git checkout whose Claude hooks are installed or removed.
type Checkout struct {
	// Repo is the checkout's root, as git resolves it.
	Repo   string
	gitDir string // git's common directory, for info/exclude
}

// gitCmd runs git on dir, ignoring git's repository environment variables
// (-C selects the checkout, even when called from a git hook).
func gitCmd(ctx context.Context, dir string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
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
	if err != nil {
		return out, fmt.Errorf("run git: %w", err)
	}
	return out, nil
}

// ResolveCheckout finds the checkout containing cwd and its git common
// directory.
func ResolveCheckout(ctx context.Context, cwd string) (*Checkout, error) {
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
	return &Checkout{Repo: root, gitDir: gitDir}, nil
}

// requireUntracked refuses a path git tracks: local settings must stay local.
func (c *Checkout) requireUntracked(ctx context.Context, path string) error {
	out, err := gitCmd(ctx, c.Repo, "ls-files", "--error-unmatch", "--", path)
	if err == nil || len(out) > 0 {
		return errors.New(path + " is tracked; refusing to change or use it for the live stream's hooks")
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return fmt.Errorf("check local settings tracking: %w", err)
	}
	return nil
}

func readSettings(root *os.Root) ([]byte, error) {
	data, err := localfs.Read(root, settingsFile, maxSettingsBytes)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read local settings: %w", err)
	}
	return data, nil
}

// HooksInstalled reports whether every hook is installed once and the
// settings file is kept out of git.
func (c *Checkout) HooksInstalled(ctx context.Context) (bool, error) {
	if err := c.requireUntracked(ctx, SettingsPath); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(c.Repo)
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
	ok, err := hooksComplete(data)
	if err != nil || !ok {
		return ok, err
	}
	return c.excluded(ctx, SettingsPath)
}

// ChangeHooks installs or removes the hooks, only after the user consented.
// Other settings and hooks (the ACP prototype's included) are kept. A lock
// protects against a concurrent installer; a second read detects edits by
// other tools. Installing also keeps the settings file out of git through
// info/exclude; removing keeps that rule and the file, which may hold user
// settings.
func (c *Checkout) ChangeHooks(ctx context.Context, install bool) (changed bool, err error) {
	if err := c.requireUntracked(ctx, SettingsPath); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(c.Repo)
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
	unlock, err := lockDir(config)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	before, err := readSettings(config)
	if err != nil {
		return false, err
	}
	after, err := mergeHooks(before, install)
	if err != nil {
		return false, err
	}
	// Exclude it even when the hooks are already installed.
	if install {
		if err := c.EnsureExcluded(ctx, SettingsPath, "/"+SettingsPath, "# Local Claude settings (entire-live)"); err != nil {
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
	if err := localfs.WriteAtomic(config, settingsFile, after, 0o600); err != nil {
		return false, fmt.Errorf("write local settings: %w", err)
	}
	return true, nil
}

// lockDir takes the installers' lock file in root; the returned function
// releases it.
func lockDir(root *os.Root) (func() error, error) {
	f, err := root.OpenFile(installLock, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("acquire %s (another installer may be running; remove a stale lock only after it exits): %w", installLock, err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("close lock file: %w", errors.Join(err, root.Remove(installLock)))
	}
	return func() error {
		if err := root.Remove(installLock); err != nil {
			return fmt.Errorf("remove lock file: %w", err)
		}
		return nil
	}, nil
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

// EnsureExcluded keeps path (relative to the checkout) out of git: unless
// git already ignores it, it appends comment and rule to the repository's
// local info/exclude.
func (c *Checkout) EnsureExcluded(ctx context.Context, path, rule, comment string) (err error) {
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
	before, err := localfs.Read(info, "exclude", maxSettingsBytes)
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

// The settings merge: pure, on settings.local.json's bytes.

type rawObject = map[string]json.RawMessage

func jsonObject(data []byte) (rawObject, error) {
	var m rawObject
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode settings object: %w", err)
	}
	if m == nil {
		return nil, errors.New("expected a JSON object, not null")
	}
	return m, nil
}

func parseSettings(data []byte) (rawObject, rawObject, error) {
	if len(data) == 0 {
		data = []byte("{}")
	}
	root, err := jsonObject(data)
	if err != nil {
		return nil, nil, fmt.Errorf("decode local settings: %w", err)
	}
	hooks := rawObject{}
	if raw, ok := root["hooks"]; ok {
		hooks, err = jsonObject(raw)
		if err != nil {
			return nil, nil, fmt.Errorf("decode hooks: %w", err)
		}
	}
	return root, hooks, nil
}

// ownHook reports whether a hook entry is ours: exactly HookCommand.
func ownHook(raw json.RawMessage) bool {
	var h struct {
		Type    string `json:"type"`
		Command string `json:"command"`
	}
	return json.Unmarshal(raw, &h) == nil && h.Type == "command" && h.Command == HookCommand
}

// stripHooks removes only our exact command, including from shared matcher
// groups. All unknown fields on other commands and on surviving groups are
// kept.
func stripHooks(raw json.RawMessage) (json.RawMessage, int, error) {
	var groups []json.RawMessage
	if err := json.Unmarshal(raw, &groups); err != nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, 0, errors.New("hook event must be an array")
	}
	kept := make([]json.RawMessage, 0, len(groups))
	removed := 0
	for _, g := range groups {
		group, err := jsonObject(g)
		if err != nil {
			return nil, 0, err
		}
		var entries []json.RawMessage
		if err := json.Unmarshal(group["hooks"], &entries); err != nil || entries == nil {
			return nil, 0, errors.New("matcher hooks must be an array")
		}
		rest := make([]json.RawMessage, 0, len(entries))
		n := 0
		for _, entry := range entries {
			if ownHook(entry) {
				n++
			} else {
				rest = append(rest, entry)
			}
		}
		removed += n
		if n == 0 {
			kept = append(kept, g)
			continue
		}
		if len(rest) == 0 {
			continue
		}
		group["hooks"], err = json.Marshal(rest)
		if err != nil {
			return nil, 0, fmt.Errorf("encode remaining hooks: %w", err)
		}
		updated, err := json.Marshal(group)
		if err != nil {
			return nil, 0, fmt.Errorf("encode hook group: %w", err)
		}
		kept = append(kept, updated)
	}
	out, err := json.Marshal(kept)
	if err != nil {
		return nil, 0, fmt.Errorf("encode retained groups: %w", err)
	}
	return out, removed, nil
}

// hookGroup is the matcher group installed for each event.
func hookGroup() (json.RawMessage, error) {
	type entry struct {
		Type    string `json:"type"`
		Command string `json:"command"`
		Timeout int    `json:"timeout"`
	}
	group := struct {
		Matcher string  `json:"matcher"`
		Hooks   []entry `json:"hooks"`
	}{Hooks: []entry{{Type: "command", Command: HookCommand, Timeout: hookTimeout}}}
	data, err := json.Marshal(group)
	if err != nil {
		return nil, fmt.Errorf("encode hook group: %w", err)
	}
	return data, nil
}

// mergeHooks removes our hooks from settings data and, to install, adds one
// group per event; everything else is kept.
func mergeHooks(data []byte, install bool) ([]byte, error) {
	root, hooks, err := parseSettings(data)
	if err != nil {
		return nil, err
	}
	removed := 0
	for event, raw := range hooks {
		updated, n, err := stripHooks(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", event, err)
		}
		if n > 0 {
			if bytes.Equal(updated, []byte("[]")) {
				delete(hooks, event)
			} else {
				hooks[event] = updated
			}
		}
		removed += n
	}
	if !install && removed == 0 {
		return data, nil
	}
	if install {
		group, err := hookGroup()
		if err != nil {
			return nil, err
		}
		for _, event := range hookEvents {
			var groups []json.RawMessage
			if raw := hooks[event]; raw != nil {
				if err := json.Unmarshal(raw, &groups); err != nil {
					return nil, fmt.Errorf("decode existing groups: %w", err)
				}
			}
			groups = append(groups, group)
			hooks[event], err = json.Marshal(groups)
			if err != nil {
				return nil, fmt.Errorf("encode event hooks: %w", err)
			}
		}
	}
	if len(hooks) == 0 {
		delete(root, "hooks")
	} else {
		root["hooks"], err = json.Marshal(hooks)
		if err != nil {
			return nil, fmt.Errorf("encode settings hooks: %w", err)
		}
	}
	out, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode merged settings: %w", err)
	}
	return append(out, '\n'), nil
}

// hooksComplete reports whether every event has exactly one of our hooks in
// a match-all group, after validating every event's shape.
func hooksComplete(data []byte) (bool, error) {
	_, hooks, err := parseSettings(data)
	if err != nil {
		return false, err
	}
	for _, raw := range hooks {
		if _, _, err := stripHooks(raw); err != nil {
			return false, err
		}
	}
	for _, event := range hookEvents {
		raw, ok := hooks[event]
		if !ok {
			return false, nil
		}
		var groups []struct {
			Matcher string            `json:"matcher"`
			Hooks   []json.RawMessage `json:"hooks"`
		}
		if err := json.Unmarshal(raw, &groups); err != nil {
			return false, fmt.Errorf("decode installed hooks: %w", err)
		}
		count := 0
		for _, g := range groups {
			if g.Matcher != "" {
				continue
			}
			for _, h := range g.Hooks {
				if ownHook(h) {
					count++
				}
			}
		}
		if count != 1 {
			return false, nil
		}
	}
	return true, nil
}
