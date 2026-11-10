// Package selfupdate keeps a released entire-stream current: at most once an
// hour, a run that launches or attaches to an agent starts `entire plugin
// upgrade stream` in the background, detached from the run, and the first
// run of a new version says it was updated.
//
// Temporary: this is for the testing phase, so testers stay on the latest
// release without upgrading by hand. Remove it once the Entire CLI updates
// its plugins itself (or tells users to), and before entire-stream is
// released more widely.
package selfupdate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	stateDirName = "entire-stream"
	stampName    = "self-update.stamp" // its mtime is the last attempt
	logName      = "self-update.log"   // the last upgrade's output
	lastName     = "last-run-version"  // the release that ran last
	interval     = time.Hour           // between attempts
	entireBin    = "entire"            // the CLI that installs plugins
	pluginName   = "stream"            // this plugin, as entire-plugin.yml names it
)

// updater is Start with its seams: the cache directory, finding entire and
// starting the upgrade.
type updater struct {
	cacheDir func() (string, error)
	lookPath func(string) (string, error)
	start    func(*exec.Cmd) error
}

// Start is the self-update of a run of release (the version goreleaser
// stamped; empty for any other build, which never updates itself). It
// returns at once and never fails the run: the upgrade runs on in the
// background, past the end of this process and of ctx, and a problem only
// leaves its trace in the log in the cache directory. errout hears, on the
// first run of a new release, which release it replaced.
func Start(ctx context.Context, release string, errout io.Writer) {
	u := updater{
		cacheDir: os.UserCacheDir,
		lookPath: exec.LookPath,
		start:    startDetached,
	}
	u.run(ctx, release, errout)
}

func (u updater) run(ctx context.Context, release string, errout io.Writer) {
	if release == "" {
		return
	}
	cache, err := u.cacheDir()
	if err != nil {
		return
	}
	dir := filepath.Join(cache, stateDirName)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return
	}
	defer root.Close()
	noteUpdated(root, release, errout)
	if !due(root) {
		return
	}
	entire, err := u.lookPath(entireBin)
	if err != nil {
		return
	}
	logFile, err := root.OpenFile(logName, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return
	}
	defer logFile.Close()
	// WithoutCancel: Ctrl-C or the run's end must not kill an upgrade half
	// done; the CLI swaps the binary with a rename, so it is safe to let it
	// finish while this binary runs.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), entire, "plugin", "upgrade", pluginName) //nolint:gosec // entire from PATH, fixed arguments
	// No stdin: nothing in the upgrade may wait for input.
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Env = append(os.Environ(),
		"ENTIRE_NO_AUTO_UPDATE=1", // the child skips the CLI's own update check
		"GIT_TERMINAL_PROMPT=0",   // listing the plugin's tags must never prompt
	)
	// Out of the terminal's reach: Ctrl-C there must not stop it.
	cmd.SysProcAttr = detached()
	if err := u.start(cmd); err != nil {
		fmt.Fprintf(logFile, "start %s: %v\n", entire, err)
	}
}

// due reports whether an hour has passed since the last attempt, and if so
// stamps this one. The stamp is written before the upgrade starts, so a
// failing upgrade is retried an hour later, not on every run, and a cache
// directory that can't be written costs nothing.
func due(dir *os.Root) bool {
	if fi, err := dir.Stat(stampName); err == nil && time.Since(fi.ModTime()) < interval {
		return false
	}
	return dir.WriteFile(stampName, nil, 0o600) == nil
}

// noteUpdated tells errout when release differs from the release that ran
// last, and records release as the last.
func noteUpdated(dir *os.Root, release string, errout io.Writer) {
	last, err := dir.ReadFile(lastName)
	switch prev := strings.TrimSpace(string(last)); {
	case err == nil && prev == release:
		return
	case err == nil && prev != "":
		fmt.Fprintf(errout, "entire-stream updated %s → %s\n", prev, release)
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return
	}
	_ = dir.WriteFile(lastName, []byte(release+"\n"), 0o600) //nolint:errcheck // a missed note is harmless
}

// startDetached starts cmd and lets it go: the run never waits for it. A
// goroutine reaps it if it ends while the run lasts, so it doesn't linger as
// a zombie (Process.Release would leave one on Unix); if the run ends first,
// the upgrade carries on and the system reaps it.
func startDetached(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start upgrade: %w", err)
	}
	go func() { _ = cmd.Wait() }() //nolint:errcheck // its outcome is in the log
	return nil
}
