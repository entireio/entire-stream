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
// maxRootSessions session IDs.
const maxHookStateBytes = 64 << 10

// hookFile is Config.HookState's content: the receiver's endpoint, so a
// restarted observer accepts the hooks of Claude processes started with the
// previous one's Env value, and the opted-in root sessions not ended yet, in
// opt-in order, so their transcripts stream again after a restart.
type hookFile struct {
	Port     int      `json:"port"`
	Token    string   `json:"token"`
	Sessions []string `json:"sessions"`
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
// Invalid entries are dropped, and at most maxRootSessions sessions are kept
// (the latest).
func loadHookState(path string, report func(string)) *hookState {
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
	for _, id := range h.file.Sessions {
		if validSessionID(id) == nil && !slices.Contains(sessions, id) {
			sessions = append(sessions, id)
		}
	}
	h.file.Sessions = sessions[max(0, len(sessions)-maxRootSessions):]
	return h
}

func readHookFile(path string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err //nolint:wrapcheck // reported with the path by the caller; ErrNotExist must stay recognizable
	}
	defer root.Close()
	return localfs.Read(root, filepath.Base(path), maxHookStateBytes) //nolint:wrapcheck // as above
}

// validToken accepts the receiver's own tokens: 32 random bytes in hex.
func validToken(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32
}

// add records root session id as opted in, if it isn't yet.
func (h *hookState) add(id string) {
	if !slices.Contains(h.file.Sessions, id) {
		h.file.Sessions = append(h.file.Sessions, id)
		h.save()
	}
}

// remove forgets root session id (ended or evicted).
func (h *hookState) remove(id string) {
	if i := slices.Index(h.file.Sessions, id); i >= 0 {
		h.file.Sessions = slices.Delete(h.file.Sessions, i, i+1)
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
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open its directory: %w", err)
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
			h.report(fmt.Sprintf("The previous observer's hook port %d is taken (%v); listening on a new one. Claude sessions started before this restart can't deliver their hooks: their transcripts still stream, but their end isn't seen. Restart them with the new %s value (or resume them with 'entire stream claude -- --resume <session>') to fix that.", h.file.Port, err, Env))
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
