package streamcmd

// The hook's channel to the running `entire stream`: a unix socket per
// session, in a folder only this user can open, which answers each
// connection with the note of the overlaps not given to the agent yet.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

const (
	// headsUpCmd is the hidden subcommand the hooks run.
	headsUpCmd = "heads-up"
	// hookWait bounds the hook subcommand, connecting and reading, and the
	// socket's wait for its acknowledgement.
	hookWait = 200 * time.Millisecond
	// maxSocketPath is the longest unix socket path (macOS's sun_path,
	// less its NUL).
	maxSocketPath = 103
	// maxNoteBytes bounds what the subcommand reads.
	maxNoteBytes = 16 << 10
	// The Claude hook events the subcommand answers.
	hookUserPromptSubmit = "UserPromptSubmit"
	hookPostToolUse      = "PostToolUse"
)

// socketDir is the folder of the sessions' sockets: entire-stream in
// $XDG_RUNTIME_DIR on Linux when it is set (the user's own, short), else in
// $TMPDIR.
func socketDir() string {
	base := os.TempDir()
	if d := os.Getenv("XDG_RUNTIME_DIR"); runtime.GOOS == "linux" && filepath.IsAbs(d) {
		base = d
	}
	return filepath.Join(base, "entire-stream")
}

// socketPath is the socket of session id streamed from checkout repo: a
// short hash of both, so the path stays under the socket path limit.
func socketPath(dir, repo, id string) string {
	sum := sha256.Sum256([]byte(repo + "\x00" + id))
	return filepath.Join(dir, hex.EncodeToString(sum[:8])+".sock")
}

// hookSocket serves a session's notes.
type hookSocket struct {
	path string
	ln   net.Listener
}

// listenHook opens session id's socket in dir (created 0700 if missing; it
// must be a folder of this user's that only it can open). A stale socket at
// the path, left by a run that crashed, is replaced: the caller holds the
// session's lock, so no other run serves it.
func listenHook(dir, repo, id string) (*hookSocket, error) {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("create %s: %w", dir, err)
	}
	if err := ownPrivateDir(dir); err != nil {
		return nil, err
	}
	path := socketPath(dir, repo, id)
	if len(path) > maxSocketPath {
		return nil, fmt.Errorf("the socket path %s is over %d bytes (set TMPDIR to a shorter folder)", path, maxSocketPath)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode().Type() != fs.ModeSocket || !ownedByMe(info) {
			return nil, fmt.Errorf("%s is not this user's socket; remove it", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("remove the stale socket %s: %w", path, err)
		}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("restrict %s: %w", path, err)
	}
	return &hookSocket{path: path, ln: ln}, nil
}

// serve answers each connection, one at a time, with h's pending note
// (nothing when there is none), until the socket closes.
func (s *hookSocket) serve(h *headsUp) {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return // closed
		}
		answer(conn, h)
	}
}

// answer writes h's note on conn, when its peer is this user, then marks
// the note's overlaps given once the subcommand acknowledges it has read
// the whole note (one byte back, within hookWait); else they stay queued
// for the next hook.
func answer(conn net.Conn, h *headsUp) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(hookWait)) //nolint:errcheck // a connection that can't take a deadline fails below
	if !peerIsMe(conn) {
		return
	}
	text, keys := h.pending()
	if _, err := io.WriteString(conn, text); err != nil || text == "" {
		return
	}
	// The end of the note, for the subcommand's read.
	if uc, ok := conn.(*net.UnixConn); !ok || uc.CloseWrite() != nil {
		return
	}
	var ack [1]byte
	if n, _ := conn.Read(ack[:]); n == 1 { //nolint:errcheck // no byte is no acknowledgement
		h.markGiven(keys)
	}
}

// close stops serving and removes the socket.
func (s *hookSocket) close() {
	_ = s.ln.Close()
	_ = os.Remove(s.path) // gone already, or left for the next run to replace
}

// runHeadsUp is the hidden `entire stream heads-up --socket <path> --event
// <name>` the Claude hooks run: it prints the note the running `entire
// stream` gives as the hook's additionalContext, or nothing (no note, no
// socket, not this user's, too slow). It always succeeds and never reads
// its input: a hook never gets in the agent's way.
func runHeadsUp(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("entire stream "+headsUpCmd, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	socket := flags.String("socket", "", "")
	event := flags.String("event", "", "")
	if flags.Parse(args) != nil || *socket == "" || (*event != hookUserPromptSubmit && *event != hookPostToolUse) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), hookWait)
	defer cancel()
	text, err := readNote(ctx, *socket)
	if err != nil || text == "" {
		return nil
	}
	var answer struct {
		Output struct {
			Event   string `json:"hookEventName"`
			Context string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	answer.Output.Event, answer.Output.Context = *event, text
	if err := json.NewEncoder(out).Encode(answer); err != nil {
		return nil // nothing to do about a closed stdout
	}
	return nil
}

// errNotMine refuses a socket, or its peer, that is not this user's.
var errNotMine = errors.New("not this user's socket")

// readNote reads the note at socket path, which must be this user's socket
// in a folder only this user can open, served by this user, and
// acknowledges it once it is read whole.
func readNote(ctx context.Context, path string) (string, error) {
	if err := ownPrivateDir(filepath.Dir(path)); err != nil {
		return "", err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", err //nolint:wrapcheck // never shown
	}
	if info.Mode().Type() != fs.ModeSocket || !ownedByMe(info) {
		return "", errNotMine
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return "", err //nolint:wrapcheck // never shown
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline) //nolint:errcheck // the read below fails instead
	}
	if !peerIsMe(conn) {
		return "", errNotMine
	}
	data, err := io.ReadAll(io.LimitReader(conn, maxNoteBytes+1))
	if err != nil {
		return "", err //nolint:wrapcheck // never shown
	}
	if len(data) > maxNoteBytes {
		return "", errors.New("the note is too long")
	}
	if len(data) > 0 {
		// The whole note was read: acknowledge it, so it is marked given.
		if _, err := conn.Write([]byte{'\n'}); err != nil {
			return "", err //nolint:wrapcheck // never shown
		}
	}
	return string(data), nil
}

// ownPrivateDir refuses dir unless it is a real folder (not a link) of
// this user's that no one else can open.
func ownPrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("the socket folder: %w", err)
	}
	if !info.IsDir() || !ownedByMe(info) || info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("the socket folder %s must be this user's, mode 0700, not a link", dir)
	}
	return nil
}

// peerIsMe reports whether conn's other end is a process of this user's.
// Where the system can't tell (peerUID's errNoPeerCred), the socket
// folder's mode is the check.
func peerIsMe(conn net.Conn) bool {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return false
	}
	rc, err := uc.SyscallConn()
	if err != nil {
		return false
	}
	uid, err := peerUID(rc)
	if errors.Is(err, errNoPeerCred) {
		return true
	}
	return err == nil && uid == os.Getuid()
}

// errNoPeerCred: this system can't name a unix socket's peer.
var errNoPeerCred = errors.New("no peer credentials here")
