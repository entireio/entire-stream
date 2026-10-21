package claude

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/entireio/entire-stream/internal/localfs"
)

// maxHookStateBytes bounds the hook state file: a port, a token and at most
// maxRootSessions session IDs with their launch directories.
const maxHookStateBytes = 256 << 10

// hookFile is Config.HookState's content: the receiver's endpoint, so a
// restarted observer accepts the hooks of Claude processes started with the
// previous one's Env value, and the opted-in root sessions whose stream isn't
// closed yet, in opt-in order, so their transcripts stream again after a
// restart. Dirs maps each of them to the directory Claude was launched in
// (the checkout root or a directory inside it; missing: the root), whose
// project store holds its transcript. Ended lists those of them Claude
// ended: their session.close wasn't acked yet, so a restart sends what's
// left and closes them.
type hookFile struct {
	Port     int               `json:"port"`
	Token    string            `json:"token"`
	Sessions []string          `json:"sessions"`
	Dirs     map[string]string `json:"dirs,omitempty"`
	Ended    []string          `json:"ended,omitempty"`
}

// hookState is the loaded hook state file; the loop goroutine owns it.
type hookState struct {
	path   string // empty: nothing is persisted
	file   hookFile
	report func(string)
	failed bool // a failed write was reported
}

// loadHookState reads path. A missing file is empty; an unreadable or
// invalid one is reported and treated as empty (the next write replaces it).
// Invalid entries are dropped (a session whose directory is not a clean
// absolute path inside repo too), and at most maxRootSessions sessions are
// kept (the latest).
func loadHookState(path string, repo checkout, report func(string)) *hookState {
	h := &hookState{path: path, report: report}
	if path == "" {
		return h
	}
	data, err := readHookFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return h
	case err == nil:
		err = json.Unmarshal(data, &h.file)
	}
	if err != nil {
		report("Ignoring the Claude hook state " + path + " (" + err.Error() + "); Claude sessions started before this observer can't deliver their hooks to it.")
		h.file = hookFile{}
		return h
	}
	if !validToken(h.file.Token) || h.file.Port < 0 || h.file.Port > 65535 {
		h.file.Port, h.file.Token = 0, ""
	}
	var sessions []string
	dirs := map[string]string{}
	for _, id := range h.file.Sessions {
		if validSessionID(id) != nil || slices.Contains(sessions, id) {
			continue
		}
		if dir, ok := h.file.Dirs[id]; ok {
			if dir != filepath.Clean(dir) || !repo.contains(dir) {
				continue
			}
			dirs[id] = dir
		}
		sessions = append(sessions, id)
	}
	h.file.Sessions = sessions[max(0, len(sessions)-maxRootSessions):]
	h.file.Dirs = map[string]string{}
	for _, id := range h.file.Sessions {
		if dir, ok := dirs[id]; ok {
			h.file.Dirs[id] = dir
		}
	}
	var ended []string
	for _, id := range h.file.Ended {
		if slices.Contains(h.file.Sessions, id) && !slices.Contains(ended, id) {
			ended = append(ended, id)
		}
	}
	h.file.Ended = ended
	return h
}

func readHookFile(path string) ([]byte, error) {
	root, err := openDir(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return localfs.Read(root, filepath.Base(path), maxHookStateBytes) //nolint:wrapcheck // as above
}

// openDir opens the hook state's directory, refusing a symbolic link there:
// a link committed to the checkout must not send the state elsewhere. The
// file itself is never followed either (localfs).
func openDir(dir string) (*os.Root, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err //nolint:wrapcheck // reported with the path by the caller; ErrNotExist must stay recognizable
	}
	if info.Mode().Type() != os.ModeDir {
		return nil, fmt.Errorf("its directory %s is not a real directory (symbolic links are refused)", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err //nolint:wrapcheck // as above
	}
	if after, err := root.Stat("."); err != nil || !os.SameFile(info, after) {
		_ = root.Close()
		return nil, fmt.Errorf("its directory %s changed while opening it", dir)
	}
	return root, nil
}

// validToken accepts the receiver's own tokens: 32 random bytes in hex.
func validToken(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32
}

// add records root session id, launched in dir, as opted in, if it isn't
// yet. Past maxRootSessions the earliest entries are forgotten.
func (h *hookState) add(id, dir string) {
	if slices.Contains(h.file.Sessions, id) && h.file.Dirs[id] == dir {
		return
	}
	if !slices.Contains(h.file.Sessions, id) {
		h.file.Sessions = append(h.file.Sessions, id)
	}
	if h.file.Dirs == nil {
		h.file.Dirs = map[string]string{}
	}
	h.file.Dirs[id] = dir
	for len(h.file.Sessions) > maxRootSessions {
		first := h.file.Sessions[0]
		h.file.Ended = slices.DeleteFunc(h.file.Ended, func(e string) bool { return e == first })
		delete(h.file.Dirs, first)
		h.file.Sessions = h.file.Sessions[1:]
	}
	h.save()
}

// dir is the directory opted-in root session id was launched in; repo
// (the checkout root) when none was saved.
func (h *hookState) dir(id, repo string) string {
	if dir, ok := h.file.Dirs[id]; ok {
		return dir
	}
	return repo
}

// isEnded reports whether root session id is recorded as ended by Claude.
func (h *hookState) isEnded(id string) bool { return slices.Contains(h.file.Ended, id) }

// setEnded records whether Claude ended opted-in root session id (its
// session.close isn't acked yet).
func (h *hookState) setEnded(id string, ended bool) {
	if !slices.Contains(h.file.Sessions, id) || h.isEnded(id) == ended {
		return
	}
	if ended {
		h.file.Ended = append(h.file.Ended, id)
	} else {
		h.file.Ended = slices.DeleteFunc(h.file.Ended, func(e string) bool { return e == id })
	}
	h.save()
}

// remove forgets root session id (its stream closed, or evicted).
func (h *hookState) remove(id string) {
	if i := slices.Index(h.file.Sessions, id); i >= 0 {
		h.file.Sessions = slices.Delete(h.file.Sessions, i, i+1)
		delete(h.file.Dirs, id)
		h.file.Ended = slices.DeleteFunc(h.file.Ended, func(e string) bool { return e == id })
		h.save()
	}
}

// save writes the file atomically (0600, its directory 0700). A failure is
// reported once; streaming goes on, but a restarted observer would not know
// the endpoint or the sessions.
func (h *hookState) save() {
	if h.path == "" {
		return
	}
	err := h.write()
	if err != nil && !h.failed {
		h.report("Cannot save the Claude hook state " + h.path + ": " + err.Error() + "; a restarted observer won't receive the hooks of Claude sessions running now.")
	}
	h.failed = err != nil
}

func (h *hookState) write() error {
	data, err := json.Marshal(h.file)
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	dir := filepath.Dir(h.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create its directory: %w", err)
	}
	root, err := openDir(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return localfs.WriteAtomic(root, filepath.Base(h.path), append(data, '\n'), 0o600) //nolint:wrapcheck // the caller adds the path
}

// listen opens the hook receiver: on the saved port with the saved token
// when there are any, so Claude processes started with the previous
// observer's Env value keep delivering their hooks. When that port is taken
// it listens on a new one, keeps the token and reports that those processes
// can't reach it. The endpoint is saved before it is returned.
func (h *hookState) listen(ctx context.Context) (net.Listener, string, error) {
	token := h.file.Token
	if token == "" {
		b := make([]byte, 32)
		if _, err := rand.Read(b); err != nil {
			return nil, "", fmt.Errorf("claude: generate the hook token: %w", err)
		}
		token = hex.EncodeToString(b)
	}
	lc := &net.ListenConfig{}
	var listener net.Listener
	if h.file.Port != 0 {
		var err error
		listener, err = lc.Listen(ctx, "tcp", "127.0.0.1:"+strconv.Itoa(h.file.Port))
		if err != nil {
			h.report(fmt.Sprintf("The previous observer's hook port %d is taken (%v); listening on a new one. Claude sessions started before this restart can't deliver their hooks: their transcripts still stream, but their end isn't seen. Restart them with the new %s value (or resume them with 'entire live claude -- --resume <session>') to fix that.", h.file.Port, err, Env))
		}
	}
	if listener == nil {
		var err error
		if listener, err = lc.Listen(ctx, "tcp", "127.0.0.1:0"); err != nil {
			return nil, "", fmt.Errorf("claude: listen for hooks: %w", err)
		}
	}
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		_ = listener.Close()
		return nil, "", errors.New("claude: the hook receiver has no TCP address")
	}
	h.file.Port, h.file.Token = addr.Port, token
	h.save()
	return listener, token, nil
}
