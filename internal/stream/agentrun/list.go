package agentrun

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
)

// Listed is one row of `entire stream list`: a session as an
// <agent>:<id> reference.
type Listed struct {
	Ref, ID  string
	Modified time.Time
	Size     int64 // -1 when unknown (Codex's: its rollouts are read where Codex saves them)
	// Lacks, when set, is the TRANSCRIPT column in place of what the stream
	// state tells: why the transcript lacks the session's last changes
	// (OpenCode's "last export failed").
	Lacks string
	// Console: the session's console host runs on this machine, and its
	// ref with --console reattaches a terminal to it.
	Console bool
}

// ReadSaved reads the saved stream of each session in the checkout's
// stream state, read only and never through a symbolic link. No state is no
// sessions.
func ReadSaved(repo string) (map[string]livestream.Saved, error) {
	root, err := OpenStreams(repo)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]livestream.Saved{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	saved, err := livestream.ReadSaved(root)
	if err != nil {
		return nil, fmt.Errorf("read the stream state %s: %w", filepath.Join(repo, StreamsDir), err)
	}
	return saved, nil
}

// OpenStreams opens the checkout's stream state directory, read only and
// never through a symbolic link; an fs.ErrNotExist when there is none.
func OpenStreams(repo string) (*os.Root, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range strings.Split(StreamsDir, "/") {
		child, err := localfs.Child(root, name)
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("the stream state's directory: %w", err)
		}
		root = child
	}
	return root, nil
}

// RelativeDir is dir relative to the checkout root ("." for the root).
func RelativeDir(repo, dir string) string {
	for _, root := range []string{repo, Resolved(repo)} {
		if rel, err := filepath.Rel(root, dir); err == nil && filepath.IsLocal(rel) {
			return rel
		}
	}
	return dir
}
