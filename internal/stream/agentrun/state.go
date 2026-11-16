package agentrun

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// The live stream's local state, relative to the checkout. .entire/tmp/ is
// ignored by the CLI's .entire/.gitignore; without it, ExcludeRule goes into
// git's info/exclude.
const (
	StateDir    = ".entire/tmp"
	StreamsDir  = StateDir + "/streams" // a stream state file per session
	LogsDir     = StateDir + "/logs"    // a status log per session (RunLog)
	maxLogBytes = 1 << 20               // then a run's log moves to <log>.1
	ExcludeRule = "/.entire/tmp/"
)

// ensureStateDir creates <repo>/.entire/tmp (0700) if missing, and refuses
// it when .entire or .entire/tmp is a symbolic link: the stream state, its
// locks and the status logs go there, and a link committed to
// a cloned checkout must not send them elsewhere.
func ensureStateDir(repo string) error {
	dir, err := openStateDir(repo, StateDir)
	if err != nil {
		return err
	}
	_ = dir.Close()
	return nil
}

// openStateDir opens folder rel of the checkout (stateDir or a folder in
// it), creating each of its folders (0700) if missing and refusing any that
// is a symbolic link. The caller closes it.
func openStateDir(repo, rel string) (*os.Root, error) {
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	path := ""
	for _, name := range strings.Split(rel, "/") {
		path = filepath.Join(path, name)
		if err := dir.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			_ = dir.Close()
			return nil, fmt.Errorf("create %s: %w", filepath.Join(repo, path), err)
		}
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if err != nil {
			return nil, fmt.Errorf("refusing the live stream's state directory %s: %w; remove it (a symbolic link there would write outside the checkout)", filepath.Join(repo, path), err)
		}
		dir = child
	}
	return dir, nil
}
