package streamobserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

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
		return nil, errors.New("claude home and checkout must be absolute")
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
		return nil, fmt.Errorf("open Claude home: %w", err)
	}
	defer home.Close()
	projects, err := localfs.Child(home, "projects")
	if err != nil {
		return nil, fmt.Errorf("open Claude projects: %w", err)
	}
	defer projects.Close()
	project, err := localfs.Child(projects, s.project)
	if err != nil {
		return nil, fmt.Errorf("open Claude project: %w", err)
	}
	return project, nil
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

// Transcript is one Claude transcript in a checkout's session store.
type Transcript struct {
	SessionID string
	Modified  time.Time
}

// Transcripts lists the transcripts in repo's Claude session store under
// home, using the same path rules as the observer. Read-only: it starts no
// capture and needs no hooks. A store that does not exist yet lists nothing.
func Transcripts(home, repo string) ([]Transcript, error) {
	store, err := claudeStore(home, repo)
	if err != nil {
		return nil, err
	}
	root, err := store.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open Claude project: %w", err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return nil, fmt.Errorf("list Claude project: %w", err)
	}
	var out []Transcript
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), ".jsonl")
		if !ok || !e.Type().IsRegular() || !sessionIDPattern.MatchString(id) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, Transcript{SessionID: id, Modified: info.ModTime()})
	}
	return out, nil
}
