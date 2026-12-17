package opencode

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	// commandTimeout bounds one opencode run (an export takes about 0.4 s).
	commandTimeout = 30 * time.Second
	// maxExport bounds an export's output; a longer one is refused.
	maxExport = 256 << 20
	// maxList bounds the session list's output.
	maxList = 16 << 20
	// maxStderr bounds what is kept of opencode's stderr, for errors.
	maxStderr = 4 << 10
)

// errTooLarge: opencode printed more than its output's bound.
var errTooLarge = errors.New("output too large")

// run runs opencode with args in dir, within commandTimeout, and returns
// its standard output, at most limit bytes. Its stderr is kept only for the
// error, as one short line. Nothing it prints is ever shown: it is session
// content.
//
// Its stdout is a file of its own (outputFile), never a pipe: opencode (a
// Bun binary) exits once its write was handed over, so to a pipe its
// output stops at the pipe's buffer (64 KiB) when the reader is a moment
// late, and still exits 0.
func run(ctx context.Context, cfg Config, dir string, limit int64, args []string) ([]byte, error) {
	name := args[0]
	if name == sessionCmd && len(args) > 1 {
		name += " " + args[1]
	}
	open := func() (*os.File, func(), error) { return outputFile(cfg.Repo) }
	if cfg.OutputDir != "" {
		open = func() (*os.File, func(), error) { return tempOutput(cfg.OutputDir) }
	}
	stdout, remove, err := open()
	if err != nil {
		return nil, fmt.Errorf("opencode %s: %w", name, err)
	}
	defer remove()
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, cfg.Bin, args...) //nolint:gosec // the user's opencode, our arguments
	cmd.Dir = dir
	cmd.Env = withoutGitOverrides(os.Environ())
	// A Ctrl-C at the terminal after opencode quit is left to the stream
	// (agentrun.Launch): it must not kill the session's last export.
	ownGroup(cmd)
	cmd.WaitDelay = time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &limitedWriter{w: &stderr, n: maxStderr}
	cmd.Stdout = stdout
	err = cmd.Run()
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return nil, fmt.Errorf("opencode %s: timed out after %s", name, commandTimeout)
	case err != nil:
		if detail := errorLine(stderr.String()); detail != "" {
			return nil, fmt.Errorf("opencode %s: %w: %s", name, err, detail)
		}
		return nil, fmt.Errorf("opencode %s: %w", name, err)
	}
	out, err := io.ReadAll(io.NewSectionReader(stdout, 0, limit+1))
	switch {
	case err != nil:
		return nil, fmt.Errorf("opencode %s: read its output: %w", name, err)
	case int64(len(out)) > limit:
		return nil, fmt.Errorf("opencode %s: %w (over %d MiB)", name, errTooLarge, limit>>20)
	}
	return out, nil
}

// outputPrefix starts the name of an opencode run's output file, in the
// folder of the session logs; nothing else there is named so.
const outputPrefix = "opencode-output-"

// outputFile is a new, empty file for an opencode run's output, in the
// checkout's folder of the session logs (.entire/tmp/opencode, 0600), and
// its removal (with closing it). Where an open file can be removed (not
// Windows) it is removed from its folder at once: what opencode prints,
// unredacted session content, is not left on disk even if this process
// dies. On Windows it is there until the run ends; one a crash left is
// removed by the first run of a later process (removeStaleOutputs).
func outputFile(repo string) (*os.File, func(), error) {
	dir, err := openLogDir(repo, "")
	if err != nil {
		return nil, nil, fmt.Errorf("create a file for its output: %w", err)
	}
	sweepOnce.Do(func() { removeStaleOutputs(dir, time.Now().Add(-staleOutput)) })
	var random [8]byte
	_, _ = rand.Read(random[:]) // never fails
	name := fmt.Sprintf("%s%d-%x", outputPrefix, os.Getpid(), random)
	f, err := dir.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = dir.Close()
		return nil, nil, fmt.Errorf("create a file for its output: %w", err)
	}
	_ = dir.Remove(name) //nolint:errcheck // may fail on Windows: then removed once closed
	return f, func() {
		_ = f.Close()
		_ = dir.Remove(name) //nolint:errcheck // gone already, but on Windows
		_ = dir.Close()
	}, nil
}

// tempOutput is outputFile's file in dir (Config.OutputDir) instead of
// the checkout, removed from it at once where an open file can be.
func tempOutput(dir string) (*os.File, func(), error) {
	f, err := os.CreateTemp(dir, outputPrefix+"*")
	if err != nil {
		return nil, nil, fmt.Errorf("create a file for its output: %w", err)
	}
	_ = os.Remove(f.Name()) // may fail on Windows: then removed once closed
	return f, func() {
		_ = f.Close()
		_ = os.Remove(f.Name()) // gone already, but on Windows
	}, nil
}

// staleOutput is how old an output file must be for a new process to
// remove it: older than any run of another process can still be using
// (commandTimeout, then the second Wait gives it), so only those a
// process that died left.
const staleOutput = 2 * commandTimeout

var sweepOnce sync.Once

// removeStaleOutputs removes the output files in dir last changed before
// before: those an earlier process left (on Windows, when it died before
// removing them). Nothing else in dir is touched.
func removeStaleOutputs(dir *os.Root, before time.Time) {
	f, err := dir.Open(".")
	if err != nil {
		return
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), outputPrefix) || !e.Type().IsRegular() {
			continue
		}
		if info, err := e.Info(); err == nil && info.ModTime().Before(before) {
			_ = dir.Remove(e.Name()) //nolint:errcheck // one removed meanwhile, or in use, stays
		}
	}
}

// withoutGitOverrides is env without git's repository overrides, which
// would make opencode see another repository (another project).
func withoutGitOverrides(env []string) []string {
	out := env[:0:0]
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR":
			continue
		}
		out = append(out, kv)
	}
	return out
}

// errorLine is the first line of opencode's stderr that says "Error",
// without control characters, at most 200 characters: why it failed, never
// session content (opencode prints none there).
func errorLine(stderr string) string {
	for line := range strings.SplitSeq(stderr, "\n") {
		line = strings.TrimSpace(strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return -1
			}
			return r
		}, line))
		if !strings.Contains(strings.ToLower(line), "error") {
			continue
		}
		if r := []rune(line); len(r) > 200 {
			line = string(r[:200]) + "…"
		}
		return line
	}
	return ""
}

type limitedWriter struct {
	w io.Writer
	n int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if keep := min(len(p), l.n); keep > 0 {
		_, _ = l.w.Write(p[:keep]) //nolint:errcheck // a bytes.Buffer
		l.n -= keep
	}
	return len(p), nil
}

// listedSession is one entry of `opencode session list --format json`
// (times in Unix ms).
type listedSession struct {
	ID        string `json:"id"`
	Directory string `json:"directory"`
	Updated   int64  `json:"updated"`
}

// sessions is OpenCode's list of the project's top-level sessions (every
// checkout of the repository: OpenCode keys a project by its first commit),
// as `opencode session list --format json` run in the checkout prints it.
// It prints nothing when there are none. Entries without a valid ID or an
// absolute directory are left out.
func sessions(ctx context.Context, cfg Config) ([]listedSession, error) {
	out, err := versioned(ctx, cfg, maxList, listArgs)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(out)) == 0 {
		return nil, nil
	}
	var all []listedSession
	if err := json.Unmarshal(out, &all); err != nil {
		return nil, fmt.Errorf("opencode session list: not the JSON list expected: %w", err)
	}
	valid := all[:0]
	for _, s := range all {
		if ValidID(s.ID) && filepath.IsAbs(s.Directory) {
			s.Directory = filepath.Clean(s.Directory)
			valid = append(valid, s)
		}
	}
	return valid, nil
}

// export is the export of session id (`opencode export <id>`, OpenCode 2's
// `opencode session export --standalone <id>`), run in the checkout: the
// session as JSON, in either version's shape.
func export(ctx context.Context, cfg Config, id string) ([]byte, error) {
	return versioned(ctx, cfg, maxExport, func(v1 bool) []string { return exportArgs(v1, id) })
}

// versioned runs the command args gives for the installed opencode's
// version, in the checkout; when the version is a guess and it fails, the
// other version's command is tried too.
func versioned(ctx context.Context, cfg Config, limit int64, args func(v1 bool) []string) ([]byte, error) {
	out, err := run(ctx, cfg, cfg.Repo, limit, args(cfg.Version.V1))
	if err != nil && cfg.Version.Guessed && ctx.Err() == nil {
		if other, otherErr := run(ctx, cfg, cfg.Repo, limit, args(!cfg.Version.V1)); otherErr == nil {
			return other, nil
		}
	}
	return out, err
}
