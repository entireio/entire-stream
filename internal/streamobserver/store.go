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
type sessionStore struct{ home, repo, project, dir, parent string }

func claudeStore(home, repo string) (*sessionStore, error) {
	if !filepath.IsAbs(home) || !filepath.IsAbs(repo) {
		return nil, errors.New("claude home and checkout must be absolute")
	}
	project := nonAlphanumeric.ReplaceAllString(repo, "-")
	return &sessionStore{home: home, repo: repo, project: project, dir: filepath.Join(home, "projects", project)}, nil
}

func validSessionID(id string) error {
	// IDs cannot become paths, device names, or terminal escapes.
	if !sessionIDPattern.MatchString(id) {
		return errors.New("invalid Claude session ID")
	}
	upper := strings.ToUpper(id)
	if upper == "CON" || upper == "PRN" || upper == "AUX" || upper == "NUL" || deviceName.MatchString(upper) {
		return errors.New("reserved session ID")
	}
	return nil
}

func (s *sessionStore) SessionFile(id string) (name, path string, err error) {
	if err := validSessionID(id); err != nil {
		return "", "", err
	}
	name = id + ".jsonl"
	if s.parent != "" {
		name = "agent-" + name
	}
	return name, filepath.Join(s.dir, name), nil
}

func (s *sessionStore) subagents(parent string) (*sessionStore, error) {
	if err := validSessionID(parent); err != nil {
		return nil, err
	}
	if s.parent != "" {
		return nil, errors.New("subagent stores must be anchored at the root session")
	}
	child := *s
	child.parent = parent
	child.dir = filepath.Join(s.dir, parent, "subagents")
	return &child, nil
}

func (s *sessionStore) directoryParts() []string {
	parts := []string{"projects", s.project}
	if s.parent != "" {
		parts = append(parts, s.parent, "subagents")
	}
	return parts
}

func (s *sessionStore) openRoot() (*os.Root, error) {
	// Every component is derived from the configured home, checkout and a
	// validated session ID, never from a hook-supplied transcript path.
	root, err := os.OpenRoot(s.home)
	if err != nil {
		return nil, fmt.Errorf("open Claude home: %w", err)
	}
	for _, part := range s.directoryParts() {
		defer root.Close()
		root, err = localfs.Child(root, part)
		if err != nil {
			return nil, fmt.Errorf("open Claude store component: %w", err)
		}
	}
	return root, nil
}

func (s *sessionStore) OpenRead(name string) (*os.File, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return nil, fmt.Errorf("open transcript file: %w", err)
	}
	return f, nil
}

func (s *sessionStore) Lstat(name string) (os.FileInfo, error) {
	if filepath.Base(name) != name {
		return nil, errors.New("invalid transcript name")
	}
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil {
		return nil, fmt.Errorf("inspect transcript file: %w", err)
	}
	return info, nil
}
