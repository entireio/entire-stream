package claude

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Why Locate or Expect refused a session. Each error wraps one of these,
// with what was found.
var (
	// ErrInvalidID: not a Claude session ID (a UUID, in practice).
	ErrInvalidID = errors.New("not a valid Claude session ID")
	// ErrSubagentID: a subagent's stream ID (<session>:agent:<agent>); its
	// root session streams it.
	ErrSubagentID = errors.New("a subagent's ID, not a session's")
	// ErrUnknownSession: no project store of the Claude home has its
	// transcript.
	ErrUnknownSession = errors.New("no such Claude session")
	// ErrOutsideCheckout: the session ran outside the checkout.
	ErrOutsideCheckout = errors.New("the Claude session is not in this checkout")
	// ErrNotRegular: its transcript, or the project store holding it, is a
	// symbolic link or not a regular file or directory.
	ErrNotRegular = errors.New("the Claude transcript or its project directory is a symbolic link or not a regular file")
	// ErrUnreadable means the session's only transcript copy couldn't be
	// read far enough to know where it ran (no cwd in its first lines, or
	// a first line over the read limit).
	ErrUnreadable = errors.New("the Claude transcript's first lines don't say where it ran")
)

const (
	// maxStores bounds the project stores Locate looks in: one per launch
	// directory Claude was ever started in.
	maxStores = 1 << 14
	// maxListStores bounds the project stores List scans: those of the
	// checkout root and its folders (and of siblings sharing its prefix).
	maxListStores = 256
	// maxStoreFiles bounds the entries List reads from one project store.
	maxStoreFiles = 1 << 14
	// maxListed bounds the sessions List returns, newest first.
	maxListed = 500
	// maxHeaders bounds the transcripts List and Latest check (their first
	// lines are read), newest first: those of siblings sharing the prefix
	// are read, then left out, without counting toward maxListed.
	maxHeaders = 1 << 14
	// maxCWDLines and maxCWDBytes bound reading a transcript's first lines
	// for its cwd. A line may hold a pasted image.
	maxCWDLines = 100
	maxCWDBytes = 16 << 20
)

// Listed is one of the checkout's sessions, as List found it.
type Listed struct {
	ID       string
	Dir      string // the folder it ran in (its transcript's cwd)
	Modified time.Time
	Size     int64
}

// checkID refuses a subagent ID and an ID that isn't a valid session ID.
func checkID(id string) error {
	if root, _, ok := strings.Cut(id, ":agent:"); ok {
		return fmt.Errorf("claude: %q is %w: use its root session %q", id, ErrSubagentID, root)
	}
	if err := validSessionID(id); err != nil {
		return fmt.Errorf("claude: %q is %w", id, ErrInvalidID)
	}
	return nil
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.ClaudeHome) {
		return errors.New("claude: the Claude home and the checkout must be absolute paths")
	}
	return nil
}

// Expect is session id that is about to be launched in dir (the checkout
// root or a folder inside it): its transcript may not exist yet. It is in
// dir's project store, where Claude will create it. When that store's name
// is long (Claude cuts it and adds a hash), the store holding the
// transcript is used if there is one, else Follow waits for it.
func Expect(cfg Config, dir, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if err := checkID(id); err != nil {
		return Session{}, err
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("claude: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	st, err := projectStore(cfg.ClaudeHome, dir)
	if err != nil {
		return Session{}, err
	}
	name, path, err := st.file(id)
	if err != nil {
		return Session{}, err
	}
	if st.prefix != "" {
		if found, _, err := st.findLong(name); err == nil && found != nil {
			st, path = found, filepath.Join(found.dir, name)
		}
	}
	return Session{ID: id, Dir: filepath.Clean(dir), Transcript: path, store: st}, nil
}

// Locate finds the transcript of session id, <id>.jsonl, in any project
// store of the Claude home, and checks that the session ran in the
// checkout: its transcript's cwd (from its first lines) is the checkout
// root or a folder inside it. If several stores have it, the newest written
// one inside the checkout is used; a copy whose cwd can't be read is
// skipped. It refuses, each with its own error (see ErrInvalidID and the
// others), an invalid ID, a subagent's ID, an unknown session, one outside
// the checkout, and a symbolic link; when the only copies can't be read, it
// says why.
func Locate(cfg Config, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if err := checkID(id); err != nil {
		return Session{}, err
	}
	names, err := storeNames(cfg.ClaudeHome, maxStores)
	if errors.Is(err, fs.ErrNotExist) {
		return Session{}, fmt.Errorf("claude: %w %s: %s does not exist", ErrUnknownSession, id, projectsDir(cfg.ClaudeHome))
	}
	if err != nil {
		return Session{}, err
	}
	if len(names) > maxStores {
		return Session{}, fmt.Errorf("claude: %s has more than %d project directories; not searching them", projectsDir(cfg.ClaudeHome), maxStores)
	}
	type found struct {
		session  Session
		modified time.Time
	}
	var inside []found
	var outside, linked string
	var unreadable error // the last copy whose cwd couldn't be read
	repo := newCheckout(cfg.Repo)
	for _, e := range names {
		file := id + ".jsonl"
		path := filepath.Join(projectsDir(cfg.ClaudeHome), e.Name(), file)
		if !e.IsDir() {
			// A linked store is only inspected, never read: is the session there?
			if _, err := os.Lstat(path); err == nil && e.Type()&fs.ModeSymlink != 0 {
				linked = filepath.Join(projectsDir(cfg.ClaudeHome), e.Name())
			}
			continue
		}
		st := newStore(cfg.ClaudeHome, "projects", e.Name())
		info, err := st.lstat(file)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return Session{}, fmt.Errorf("claude: session %s: %w", id, err)
		}
		if !info.Mode().IsRegular() {
			linked = path
			continue
		}
		cwd, err := st.cwd(file)
		if err != nil {
			unreadable = fmt.Errorf("claude: session %s (%s): %w: %w", id, path, ErrUnreadable, err)
			continue
		}
		if !repo.contains(cwd) {
			outside = cwd
			continue
		}
		st.launch = cwd
		inside = append(inside, found{Session{ID: id, Dir: cwd, Transcript: path, store: st}, info.ModTime()})
	}
	switch {
	case len(inside) > 0:
		return slices.MaxFunc(inside, func(a, b found) int { return a.modified.Compare(b.modified) }).session, nil
	case outside != "":
		return Session{}, fmt.Errorf("claude: %w: session %s ran in %q, outside %q", ErrOutsideCheckout, id, outside, cfg.Repo)
	case unreadable != nil:
		return Session{}, unreadable
	case linked != "":
		return Session{}, fmt.Errorf("claude: session %s: %w: %s", id, ErrNotRegular, linked)
	}
	return Session{}, fmt.Errorf("claude: %w %s in %s", ErrUnknownSession, id, projectsDir(cfg.ClaudeHome))
}

// List returns the checkout's sessions, newest first: the transcripts of
// the project stores whose name starts with the checkout root's encoded
// path whose cwd is the checkout root or a folder inside it (the encoding
// is lossy: /repo-other's sessions share /repo's prefix and are left out).
// It lists at most 500 sessions, reading the first lines of at most the
// newest 16 384 transcripts to find them; symbolic links are skipped.
func List(cfg Config) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	names, err := storeNames(cfg.ClaudeHome, maxStores)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	repo := newCheckout(cfg.Repo)
	prefixes := repo.encoded()
	type candidate struct {
		store *store
		name  string
		info  fs.FileInfo
	}
	var candidates []candidate
	stores := 0
	for _, e := range names {
		if !e.IsDir() || !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(e.Name(), p) }) {
			continue
		}
		if stores++; stores > maxListStores {
			break
		}
		st := newStore(cfg.ClaudeHome, "projects", e.Name())
		files, err := st.readDir(maxStoreFiles)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			id, ok := strings.CutSuffix(file.Name(), ".jsonl")
			if !ok || !file.Type().IsRegular() || validSessionID(id) != nil {
				continue
			}
			info, err := file.Info()
			if err != nil {
				continue // removed since
			}
			candidates = append(candidates, candidate{st, file.Name(), info})
		}
	}
	slices.SortFunc(candidates, func(a, b candidate) int {
		return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.name, b.name))
	})
	var listed []Listed
	for i, c := range candidates {
		if i >= maxHeaders || len(listed) >= maxListed {
			break
		}
		cwd, err := c.store.cwd(c.name)
		if err != nil || !repo.contains(cwd) {
			continue
		}
		listed = append(listed, Listed{ID: strings.TrimSuffix(c.name, ".jsonl"), Dir: cwd, Modified: c.info.ModTime(), Size: c.info.Size()})
	}
	return listed, nil
}

// Latest is the newest session launched in dir (the checkout root or a
// folder inside it): the most recently written transcript in dir's project
// store, the one `claude --continue` run in dir continues. When that
// store's name is long (Claude cuts it and adds a hash), it is the newest
// transcript of the stores with its prefix whose cwd encodes as dir does, as
// Claude decides. It wraps ErrUnknownSession when there is none, and
// ErrOutsideCheckout when dir is outside the checkout. Symbolic links are
// skipped.
func Latest(cfg Config, dir string) (Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return Listed{}, err
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Listed{}, fmt.Errorf("claude: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	st, err := projectStore(cfg.ClaudeHome, dir)
	if err != nil {
		return Listed{}, err
	}
	if st.prefix != "" {
		return latestLong(cfg, st)
	}
	files, err := st.readDir(maxStoreFiles)
	if errors.Is(err, fs.ErrNotExist) {
		return Listed{}, fmt.Errorf("claude: %w launched in %s (%s does not exist)", ErrUnknownSession, dir, st.dir)
	}
	if err != nil {
		return Listed{}, err
	}
	var newest Listed
	for _, file := range files {
		id, ok := strings.CutSuffix(file.Name(), ".jsonl")
		if !ok || !file.Type().IsRegular() || validSessionID(id) != nil {
			continue
		}
		info, err := file.Info()
		if err != nil {
			continue // removed since
		}
		if newest.ID == "" || info.ModTime().After(newest.Modified) {
			newest = Listed{ID: id, Dir: filepath.Clean(dir), Modified: info.ModTime(), Size: info.Size()}
		}
	}
	if newest.ID == "" {
		return Listed{}, fmt.Errorf("claude: %w launched in %s (none in %s)", ErrUnknownSession, dir, st.dir)
	}
	return newest, nil
}

// latestLong is Latest for a launch directory whose project store is known
// only by its prefix (st.prefix): of the transcripts in the stores with that
// prefix, newest first (the first lines of at most maxHeaders read), the
// first whose cwd has the launch directory's encoded name.
func latestLong(cfg Config, st *store) (Listed, error) {
	_, stores, err := st.findLong("")
	if errors.Is(err, fs.ErrNotExist) {
		return Listed{}, fmt.Errorf("claude: %w launched in %s (%s does not exist)", ErrUnknownSession, st.launch, projectsDir(cfg.ClaudeHome))
	}
	if err != nil {
		return Listed{}, err
	}
	type candidate struct {
		store *store
		id    string
		info  fs.FileInfo
	}
	var candidates []candidate
	for _, s := range stores {
		files, err := s.readDir(maxStoreFiles)
		if err != nil {
			continue // removed since, or unreadable: not this folder's
		}
		for _, file := range files {
			id, ok := strings.CutSuffix(file.Name(), ".jsonl")
			if !ok || !file.Type().IsRegular() || validSessionID(id) != nil {
				continue
			}
			if info, err := file.Info(); err == nil {
				candidates = append(candidates, candidate{s, id, info})
			}
		}
	}
	slices.SortFunc(candidates, func(a, b candidate) int {
		return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.id, b.id))
	})
	want := encodeDir(st.launch)
	for i, c := range candidates {
		if i >= maxHeaders {
			break
		}
		if cwd, err := c.store.cwd(c.id + ".jsonl"); err == nil && encodeDir(filepath.Clean(cwd)) == want {
			return Listed{ID: c.id, Dir: st.launch, Modified: c.info.ModTime(), Size: c.info.Size()}, nil
		}
	}
	return Listed{}, fmt.Errorf("claude: %w launched in %s (none in %s)", ErrUnknownSession, st.launch, st.dir)
}

// storeNames lists the entries of <home>/projects, at most limit+1 of them.
func storeNames(home string, limit int) ([]fs.DirEntry, error) {
	return newStore(home, "projects").readDir(limit)
}

// readDir lists s's entries, at most limit+1 of them, without following
// links.
func (s *store) readDir(limit int) ([]fs.DirEntry, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open Claude project directory: %w", err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(limit + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list Claude project directory %s: %w", s.dir, err)
	}
	return entries, nil
}

// cwd is the cwd of transcript name's first line that has one, read from
// its first lines (bounded). Every conversation line carries it.
func (s *store) cwd(name string) (string, error) {
	f, err := s.openRead(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	lines := bufio.NewScanner(io.LimitReader(f, maxCWDBytes))
	lines.Buffer(nil, maxCWDBytes)
	for i := 0; i < maxCWDLines && lines.Scan(); i++ {
		var line struct {
			CWD string `json:"cwd"`
		}
		if json.Unmarshal(lines.Bytes(), &line) == nil && line.CWD != "" {
			return line.CWD, nil
		}
	}
	if err := lines.Err(); err != nil {
		return "", fmt.Errorf("read the transcript's first lines: %w", err)
	}
	return "", errors.New("the transcript's first lines name no working directory (cwd) yet")
}
