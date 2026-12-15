package cursor

import (
	"crypto/md5" //nolint:gosec // Cursor's own naming of its chat folders, not a security use
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Folder names in Cursor's data and config folders.
const (
	projectsFolder       = "projects"
	transcriptsFolder    = "agent-transcripts"
	chatsFolder          = "chats"
	metaFile             = "meta.json"
	storeFile            = "store.db"
	workspaceTrustedFile = ".workspace-trusted"
)

// maxMeta bounds reading a meta.json.
const maxMeta = 1 << 16

// sessionIDPattern is what a Cursor session ID is: a UUID (Cursor makes
// v4s, and --new-session-id must be one). It never is a path, a device
// name or a terminal escape, and Cursor's file name for it
// (encodeURIComponent, then % as _) is the ID itself.
var sessionIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// ValidID reports whether id is a Cursor session ID.
func ValidID(id string) bool { return sessionIDPattern.MatchString(id) }

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]+`)

// folderName is Cursor's name for the projects folder of workspace dir
// (workspace-paths.js): every run of characters other than ASCII letters and
// digits becomes one -, and leading and trailing - are dropped. There is no
// length limit.
func folderName(dir string) string {
	return strings.Trim(nonAlnum.ReplaceAllString(dir, "-"), "-")
}

// bucketName is Cursor's name for the chats folder of the sessions run in
// dir (state/index.ts): the hex MD5 of the path.
func bucketName(dir string) string {
	sum := md5.Sum([]byte(dir)) //nolint:gosec // as above
	return hex.EncodeToString(sum[:])
}

// physical is the folder as a process running in dir sees its working
// directory (process.cwd(), links resolved), which names Cursor's folders.
// dir is returned as is when it can't be resolved.
func physical(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

// place is a folder below one of Cursor's folders (base, which may be a
// link the user made); every part below base is opened without following
// links.
type place struct {
	base  string
	parts []string
	dir   string // base and parts joined, for messages and watching
}

func newPlace(base string, parts ...string) place {
	return place{base: base, parts: parts, dir: filepath.Join(append([]string{base}, parts...)...)}
}

// transcriptsPlace is the folder of the transcripts of the sessions run in
// the folder named folder.
func transcriptsPlace(cfg Config, folder string) place {
	return newPlace(cfg.DataDir, projectsFolder, folder, transcriptsFolder)
}

// sessionPlace is the folder of session id's transcript.
func sessionPlace(cfg Config, folder, id string) place {
	return newPlace(cfg.DataDir, projectsFolder, folder, transcriptsFolder, id)
}

// transcriptPath is session id's transcript, run in the folder named folder.
func transcriptPath(cfg Config, folder, id string) string {
	return filepath.Join(sessionPlace(cfg, folder, id).dir, id+".jsonl")
}

// ErrNotRegular: a transcript, or a folder on its way, is a symbolic link
// or not a regular file or directory.
var ErrNotRegular = errors.New("the Cursor transcript or a folder on its way is a symbolic link or not a regular file")

// open opens the folder. A missing one wraps fs.ErrNotExist.
func (p place) open() (*os.Root, error) {
	root, err := os.OpenRoot(p.base)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", p.base, err)
	}
	path := p.base
	for _, name := range p.parts {
		path = filepath.Join(path, name)
		child, err := localfs.Child(root, name)
		if err != nil {
			// localfs.Child has no sentinel for a link or a file: look again.
			if info, lerr := root.Lstat(name); lerr == nil && info.Mode().Type() != os.ModeDir {
				err = fmt.Errorf("%w: %s", ErrNotRegular, path)
			}
		}
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
		root = child
	}
	return root, nil
}

// openRead opens file name of the folder read-only, refusing links on every
// component below its base.
func (p place) openRead(name string) (*os.File, error) {
	root, err := p.open()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return nil, fmt.Errorf("open transcript: %w", err)
	}
	return f, nil
}

// stat is file name of the folder, which must be a regular file: ok is
// false, with no error, when it or the folder doesn't exist.
func (p place) stat(name string) (info fs.FileInfo, ok bool, err error) {
	root, err := p.open()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer root.Close()
	return statIn(root, name)
}

func statIn(root *os.Root, name string) (fs.FileInfo, bool, error) {
	info, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspect %s: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return nil, false, ErrNotRegular
	}
	return info, true, nil
}

// dirs lists the real folders in the folder, at most limit+1 of them; a
// missing folder has none.
func (p place) dirs(limit int) ([]string, error) {
	root, err := p.open()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return dirsIn(root, p.dir, limit)
}

func dirsIn(root *os.Root, path string, limit int) ([]string, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(limit + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list %s: %w", path, err)
	}
	var names []string
	for _, e := range entries {
		if e.Type() == fs.ModeDir {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// meta is what this package reads of a session's meta.json.
type meta struct {
	valid           bool // Cursor accepts it: createdAtMs is a number
	CWD             string
	HasConversation bool
	IsSubagent      bool
	Updated         time.Time // zero when not set
}

// readMeta reads chat folder id's meta.json in bucket root as Cursor does
// (chat-session-meta.ts): a file that is missing, not JSON or has no
// numeric createdAtMs is not valid, and Cursor then rebuilds it from the
// chat's database, which this package doesn't read.
func readMeta(bucket *os.Root, id string) meta {
	chat, err := localfs.Child(bucket, id)
	if err != nil {
		return meta{}
	}
	defer chat.Close()
	data, err := localfs.Read(chat, metaFile, maxMeta)
	if err != nil {
		return meta{}
	}
	var raw struct {
		CreatedAtMs     any `json:"createdAtMs"`
		UpdatedAtMs     any `json:"updatedAtMs"`
		HasConversation any `json:"hasConversation"`
		IsSubagent      any `json:"isSubagent"`
		CWD             any `json:"cwd"`
	}
	if json.Unmarshal(data, &raw) != nil {
		return meta{}
	}
	if _, ok := finite(raw.CreatedAtMs); !ok {
		return meta{}
	}
	m := meta{valid: true, HasConversation: raw.HasConversation == true, IsSubagent: raw.IsSubagent == true}
	if cwd, ok := raw.CWD.(string); ok {
		m.CWD = cwd
	}
	if ms, ok := finite(raw.UpdatedAtMs); ok && ms > 0 {
		m.Updated = time.UnixMilli(int64(math.Floor(ms)))
	}
	return m
}

// readWorkspacePath reads workspacePath from projects/<folder>/.workspace-trusted
// when present and valid JSON. Returns "" if missing or unreadable.
func readWorkspacePath(cfg Config, folder string) string {
	root, err := newPlace(cfg.DataDir, projectsFolder, folder).open()
	if err != nil {
		return ""
	}
	defer root.Close()
	data, err := localfs.Read(root, workspaceTrustedFile, maxMeta)
	if err != nil {
		return ""
	}
	var raw struct {
		WorkspacePath string `json:"workspacePath"`
	}
	if json.Unmarshal(data, &raw) != nil {
		return ""
	}
	return raw.WorkspacePath
}

func finite(v any) (float64, bool) {
	f, ok := v.(float64)
	return f, ok && !math.IsInf(f, 0) && !math.IsNaN(f)
}
