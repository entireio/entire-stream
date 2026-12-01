package agentrun

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// RunDir is the per-user folder of the console's sockets and registry:
// entire-stream in the user's own temp folder, whose ACL keeps others out.
func RunDir() (string, error) {
	dir := filepath.Join(os.TempDir(), "entire-stream")
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("create %s: %w", dir, err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return "", fmt.Errorf("check %s: %w", dir, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("refusing %s: not a folder (a link?); remove it", dir)
	}
	return dir, nil
}
