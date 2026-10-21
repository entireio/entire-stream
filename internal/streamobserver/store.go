package streamobserver

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

var nonAlphanumeric = regexp.MustCompile(`[^a-zA-Z0-9]`)
var sessionIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}$`)
var deviceName = regexp.MustCompile(`^(COM|LPT)[0-9]$`)

// sessionStore resolves names independently of hook-supplied paths. The home
// may be a user-managed symlink; the folders below it (folders) may not.
type sessionStore struct {
	home, repo string
	folders    []string // opened one by one below home, never through links
	dir        string
	label      string // "Claude", "Pi": for messages
	flat       bool   // Pi only: one folder for every checkout (see headerCwd)
	parent     string // Claude subagent store: the root session that owns it
}

func newStore(home, repo, label string, folders ...string) *sessionStore {
	return &sessionStore{home: home, repo: repo, folders: folders, label: label,
		dir: filepath.Join(append([]string{home}, folders...)...)}
}

// claudeStore: Claude encodes the launch directory by replacing
// non-ASCII-alphanumerics with '-'.
func claudeStore(home, repo string) (*sessionStore, error) {
	if !filepath.IsAbs(home) || !filepath.IsAbs(repo) {
		return nil, errors.New("claude home and checkout must be absolute")
	}
	return newStore(home, repo, "Claude", "projects", nonAlphanumeric.ReplaceAllString(repo, "-")), nil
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

// subagents is a root session's standard child transcript store
// (<session-id>/subagents), derived from this store, never from a hook path.
func (s *sessionStore) subagents(parent string) (*sessionStore, error) {
	if err := validSessionID(parent); err != nil {
		return nil, err
	}
	if s.parent != "" {
		return nil, errors.New("subagent stores must be anchored at the root session")
	}
	child := newStore(s.home, s.repo, s.label, append(slices.Clone(s.folders), parent, "subagents")...)
	child.parent = parent
	return child, nil
}

func (s *sessionStore) openRoot() (*os.Root, error) {
	// dir was derived from explicit home + repo, never from transcript_path.
	root, err := os.OpenRoot(s.home)
	if err != nil {
		return nil, fmt.Errorf("open %s home: %w", s.label, err)
	}
	for _, folder := range s.folders {
		child, err := localfs.Child(root, folder)
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("open %s session folder: %w", s.label, err)
		}
		root = child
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

// piStore is this checkout's Pi session folder under agentDir, or
// sessionDir itself when Pi is configured with one folder for every
// checkout (flat: each file's header then names its checkout).
func piStore(agentDir, sessionDir, repo string) (*sessionStore, error) {
	if !filepath.IsAbs(repo) {
		return nil, errors.New("checkout must be absolute")
	}
	if sessionDir != "" {
		if !filepath.IsAbs(sessionDir) {
			return nil, errors.New("pi session directory must be absolute")
		}
		s := newStore(sessionDir, repo, "Pi")
		s.flat = true
		return s, nil
	}
	if !filepath.IsAbs(agentDir) {
		return nil, errors.New("pi agent directory must be absolute")
	}
	return newStore(agentDir, repo, "Pi", "sessions", piProject(repo)), nil
}

// piProject is Pi's folder name for a checkout (getDefaultSessionDir).
func piProject(repo string) string {
	trimmed := strings.TrimPrefix(strings.TrimPrefix(repo, "/"), `\`)
	return "--" + strings.NewReplacer("/", "-", `\`, "-", ":", "-").Replace(trimmed) + "--"
}

// piFile checks a session file path the Pi extension reported: it must sit
// directly in this store and be named <timestamp>_<id>.jsonl. It returns
// the file's name in the store.
func (s *sessionStore) piFile(id, path string) (string, error) {
	if !sessionIDPattern.MatchString(id) {
		return "", errors.New("invalid Pi session ID")
	}
	name := filepath.Base(path)
	if filepath.Clean(filepath.Dir(path)) != filepath.Clean(s.dir) || !strings.HasSuffix(name, "_"+id+".jsonl") {
		return "", errors.New("session file is not in this checkout's Pi session folder")
	}
	return name, nil
}

// headerCwd is the checkout a Pi session file belongs to (its header line).
// The file does not exist until Pi's first answer (os.ErrNotExist).
func (s *sessionStore) headerCwd(name string) (string, error) {
	f, err := s.OpenRead(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	line, err := bufio.NewReader(io.LimitReader(f, 64<<10)).ReadBytes('\n')
	if err != nil {
		return "", fmt.Errorf("read Pi session header: %w", err)
	}
	var h piEntry
	if json.Unmarshal(line, &h) != nil || h.Type != "session" {
		return "", errors.New("pi session file has no header")
	}
	return h.Cwd, nil
}
