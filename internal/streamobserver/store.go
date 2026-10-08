package streamobserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

var nonAlphanumeric = regexp.MustCompile(`[^a-zA-Z0-9]`)
var sessionIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}$`)
var deviceName = regexp.MustCompile(`^(COM|LPT)[0-9]$`)

// sessionStore resolves names independently of hook-supplied paths. Claude
// encodes the launch directory by replacing non-ASCII-alphanumerics with '-'.
// The home may be a user-managed symlink; directories within it may not.
type sessionStore struct{ home, repo, project, dir string }

func claudeStore(home, repo string) (*sessionStore, error) {
	if !filepath.IsAbs(home) || !filepath.IsAbs(repo) {
		return nil, errors.New("Claude home and checkout must be absolute")
	}
	project := nonAlphanumeric.ReplaceAllString(repo, "-")
	return &sessionStore{home: home, repo: repo, project: project, dir: filepath.Join(home, "projects", project)}, nil
}

func (s *sessionStore) SessionFile(id string) (name, path string, err error) {
	// IDs cannot become paths, device names, or terminal escapes.
	if !sessionIDPattern.MatchString(id) {
		return "", "", errors.New("invalid Claude session ID")
	}
	upper := strings.ToUpper(id)
	if upper == "CON" || upper == "PRN" || upper == "AUX" || upper == "NUL" || deviceName.MatchString(upper) {
		return "", "", errors.New("reserved session ID")
	}
	name = id + ".jsonl"
	return name, filepath.Join(s.dir, name), nil
}

func (s *sessionStore) openRoot() (*os.Root, error) {
	// dir was derived from explicit home + repo, never from transcript_path.
	home, err := os.OpenRoot(s.home)
	if err != nil {
		return nil, err
	}
	defer home.Close()
	projects, err := localfs.Child(home, "projects")
	if err != nil {
		return nil, err
	}
	defer projects.Close()
	return localfs.Child(projects, s.project)
}

func (s *sessionStore) OpenRead(name string) (*os.File, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return localfs.OpenRead(root, name)
}

func (s *sessionStore) Lstat(name string) (os.FileInfo, error) {
	if filepath.Base(name) != name {
		return nil, fmt.Errorf("invalid transcript name")
	}
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return root.Lstat(name)
}
