package agentrun

// The agent's note: the channel from the agent's hook to the running
// `entire stream`, a unix socket per session in a folder only this user can
// open, which answers each connection with the note of the overlaps not
// given to the agent yet; and the hidden subcommand the hook runs
// (NoteHook), which an agent's command fills with the agent's hook format.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	// HeadsUpCmd is the hidden subcommand the hooks run.
	HeadsUpCmd = "heads-up"
	// hookWait bounds the hook subcommand, connecting and reading, and the
	// socket's wait for its acknowledgement.
	hookWait = 200 * time.Millisecond
	// maxSocketPath is the longest unix socket path (macOS's sun_path,
	// less its NUL).
	maxSocketPath = 103
	// maxNoteBytes bounds what the subcommand reads.
	maxNoteBytes = 16 << 10
	// sessionFlag names the streamed session to the subcommand.
	sessionFlag = "--session"
)

// SocketDir is the folder of the sessions' sockets: entire-stream in
// $XDG_RUNTIME_DIR on Linux when that is an absolute path to an existing
// folder of this user's (the user's own, short), else entire-stream-<uid>
// in $TMPDIR (named by the user, so one user's folder in a shared /tmp
// doesn't lock others out).
func SocketDir() string {
	if d := os.Getenv("XDG_RUNTIME_DIR"); runtime.GOOS == "linux" && filepath.IsAbs(d) {
		if info, err := os.Lstat(d); err == nil && info.IsDir() && ownedByMe(info) { //nolint:gosec // the user's own runtime folder, checked here
			return filepath.Join(d, "entire-stream")
		}
	}
	return filepath.Join(os.TempDir(), "entire-stream-"+strconv.Itoa(os.Getuid()))
}

// socketPath is the socket of session id streamed from checkout repo by
// the run named nonce: a short hash of both and the nonce, so the path
// stays under the socket path limit.
func socketPath(dir, repo, id, nonce string) string {
	sum := sha256.Sum256([]byte(repo + "\x00" + id))
	return filepath.Join(dir, hex.EncodeToString(sum[:8])+"-"+nonce+".sock")
}

// NoteSocket serves a session's notes.
type NoteSocket struct {
	path string
	ln   net.Listener
}

// listenHook opens session id's socket in dir (created 0700 if missing; it
// must be a folder of this user's, not a link, and one that others can
// open is made 0700), named with a random nonce per run: a claude left by
// a run that crashed, its hooks still naming that run's socket, can't take
// a later run's notes. A stale socket at the path is replaced.
func listenHook(dir, repo, id string) (*NoteSocket, error) {
	if !peerChecked {
		return nil, errNoPeerCred
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("create %s: %w", dir, err)
	}
	if info, err := os.Lstat(dir); err == nil && info.IsDir() && ownedByMe(info) && info.Mode().Perm()&0o077 != 0 {
		if err := os.Chmod(dir, 0o700); err != nil { //nolint:gosec // a folder: 0700 is private
			return nil, fmt.Errorf("restrict %s: %w", dir, err)
		}
	}
	if err := ownPrivateDir(dir); err != nil {
		return nil, err
	}
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, fmt.Errorf("name the socket: %w", err)
	}
	path := socketPath(dir, repo, id, hex.EncodeToString(nonce[:]))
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
	return &NoteSocket{path: path, ln: ln}, nil
}

// settingsSuffix ends the merged --settings file beside a session's socket.
const settingsSuffix = ".settings.json"

// settingsPath is the merged --settings file of the socket at sock.
func settingsPath(sock string) string {
	return strings.TrimSuffix(sock, ".sock") + settingsSuffix
}

// pruneStale removes, from socket folder dir (already checked private),
// what runs that ended without cleaning up (killed, crashed) left: this
// user's sockets that no one answers and the merged settings whose socket
// no one answers. A socket a run serves is kept, and so are its settings
// (its claude may read them again); so is keep, this run's own socket.
func pruneStale(dir, keep string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		var sock string
		switch {
		case strings.HasSuffix(name, ".sock"):
			sock = filepath.Join(dir, name)
		case strings.HasSuffix(name, settingsSuffix):
			sock = filepath.Join(dir, strings.TrimSuffix(name, settingsSuffix)+".sock")
		default:
			continue
		}
		path := filepath.Join(dir, name)
		if sock == keep || answers(sock) {
			continue
		}
		if info, err := os.Lstat(path); err == nil && ownedByMe(info) {
			_ = os.Remove(path) // best effort: the next run tries again
		}
	}
}

// answers reports whether a run serves the socket at path: it is this
// user's socket and takes a connection.
func answers(path string) bool {
	info, err := os.Lstat(path)
	if err != nil || info.Mode().Type() != fs.ModeSocket || !ownedByMe(info) {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), hookWait)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return false
	}
	_ = conn.Close() // unread: its run's answer ends at once, nothing given
	return true
}

// serve answers each connection, one at a time, with h's pending note
// (nothing when there is none), until the socket closes.
func (s *NoteSocket) serve(h *HeadsUp) {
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
func answer(conn net.Conn, h *HeadsUp) {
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
func (s *NoteSocket) close() {
	_ = s.ln.Close()
	_ = os.Remove(s.path) // gone already, or left for the next run to replace
}

// NoteHook is an agent's heads-up hook: the hidden `entire stream heads-up
// --socket <path> --session <id> --event <name>` its hooks run (Run), with
// what is the agent's: the events it answers, its input's bound, which
// input is its session's main agent's, and its answer's format.
type NoteHook struct {
	Events   []string // the hook events it answers
	MaxInput int      // bounds the hook's input (its stdin) read
	// Accept reports whether the hook whose input is input fired in the main
	// agent of the streamed session.
	Accept func(input []byte, session string) bool
	// Write prints the note text as the agent reads a hook's answer.
	Write func(w io.Writer, event, text string) error
}

// Run prints the note the running `entire stream` gives, as the hook's
// answer, or nothing (no note, no socket, not this user's, too slow). It
// first reads the hook's input (in) and prints nothing, without connecting,
// unless Accept says the hook fired in the main agent of the streamed
// session (not a subagent, whose context ends with it; not another
// conversation of the agent; not when it can't tell): the note then stays
// queued for the session's main agent. It always succeeds, within hookWait
// in all: a hook never gets in the agent's way.
func (k NoteHook) Run(args []string, in io.Reader, out io.Writer) error {
	flags := flag.NewFlagSet("entire stream "+HeadsUpCmd, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	socket := flags.String("socket", "", "")
	event := flags.String("event", "", "")
	session := flags.String(strings.TrimPrefix(sessionFlag, "--"), "", "")
	if flags.Parse(args) != nil || *socket == "" || *session == "" || !slices.Contains(k.Events, *event) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), hookWait)
	defer cancel()
	data, err := readHookInput(ctx, in, k.MaxInput)
	if err != nil || !k.Accept(data, *session) {
		return nil
	}
	note, err := dialNote(ctx, *socket)
	if err != nil {
		return nil
	}
	defer note.Close()
	text, err := note.read()
	if err != nil || text == "" {
		return nil
	}
	if err := k.Write(out, *event, text); err != nil {
		return nil // not printed: not acknowledged, so it stays queued
	}
	// Printed: acknowledge it, so it is marked given. A note printed but
	// not acknowledged is given again (a repeated FYI); one acknowledged
	// but not printed would be lost.
	_ = note.ack() //nolint:errcheck // unacknowledged, the next hook gives it again
	return nil
}

// NoteHookCommand is the shell command line of a hook that runs exe's
// heads-up subcommand on socket for session and event, every argument
// shell-quoted.
func NoteHookCommand(exe, socket, session, event string) string {
	return shellQuote(exe) + " " + HeadsUpCmd + " --socket " + shellQuote(socket) +
		" " + sessionFlag + " " + shellQuote(session) + " --event " + event
}

// shellQuote quotes s for a POSIX shell: in single quotes, each single
// quote in s closed, escaped and reopened.
func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// readHookInput reads the hook's input from in, at most limit bytes, until
// in ends or ctx does: a stdin that stays open is no answer, and its read is
// left behind (the subcommand exits). An input over limit is refused, its
// rest read and dropped until in ends or ctx does, so the agent's write of
// it doesn't fail on a closed pipe.
func readHookInput(ctx context.Context, in io.Reader, limit int) ([]byte, error) {
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(io.LimitReader(in, int64(limit)+1))
		if err == nil && len(data) > limit {
			_, err = io.Copy(io.Discard, in)
		}
		done <- result{data, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			return nil, r.err
		}
		if len(r.data) > limit {
			return nil, errors.New("the hook input is too long")
		}
		return r.data, nil
	case <-ctx.Done():
		return nil, ctx.Err() //nolint:wrapcheck // never shown
	}
}

// errNotMine refuses a socket, or its peer, that is not this user's.
var errNotMine = errors.New("not this user's socket")

// noteConn is a connection to a session's socket.
type noteConn struct{ net.Conn }

// dialNote connects to socket path, which must be this user's socket in a
// folder only this user can open, served by this user.
func dialNote(ctx context.Context, path string) (*noteConn, error) {
	if !peerChecked {
		return nil, errNoPeerCred
	}
	if err := ownPrivateDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err //nolint:wrapcheck // never shown
	}
	if info.Mode().Type() != fs.ModeSocket || !ownedByMe(info) {
		return nil, errNotMine
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err //nolint:wrapcheck // never shown
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline) //nolint:errcheck // the read fails instead
	}
	if !peerIsMe(conn) {
		_ = conn.Close()
		return nil, errNotMine
	}
	return &noteConn{conn}, nil
}

// read reads the whole note ("" when there is none).
func (c *noteConn) read() (string, error) {
	data, err := io.ReadAll(io.LimitReader(c, maxNoteBytes+1))
	if err != nil {
		return "", err //nolint:wrapcheck // never shown
	}
	if len(data) > maxNoteBytes {
		return "", errors.New("the note is too long")
	}
	return string(data), nil
}

// ack tells the socket the note was given to the agent.
func (c *noteConn) ack() error {
	_, err := c.Write([]byte{'\n'})
	return err //nolint:wrapcheck // never shown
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

// peerChecked: the socket's peer can be checked here (peerCredentials, a
// variable for tests). Without it the socket isn't used, either end: the
// folder's mode alone would trust any caller that got in.
var peerChecked = peerCredentials

// peerIsMe reports whether conn's other end is a process of this user's;
// false where the system can't tell.
func peerIsMe(conn net.Conn) bool {
	uc, ok := conn.(*net.UnixConn)
	if !ok || !peerChecked {
		return false
	}
	rc, err := uc.SyscallConn()
	if err != nil {
		return false
	}
	uid, err := peerUID(rc)
	return err == nil && uid == os.Getuid()
}

// errNoPeerCred: this system can't name a unix socket's peer.
var errNoPeerCred = errors.New("no peer credentials here")

// PeerChecked reports whether this system can check the socket's caller:
// without it the agent isn't given a hook (its note would trust any caller
// that reached the socket).
func PeerChecked() bool { return peerChecked }

// ListenNotes opens session id's socket for checkout repo in this user's
// socket folder (SocketDir), and removes what runs that ended without
// cleaning up left there.
func ListenNotes(repo, id string) (*NoteSocket, error) {
	sock, err := listenHook(SocketDir(), repo, id)
	if err != nil {
		return nil, err
	}
	pruneStale(filepath.Dir(sock.path), sock.path)
	return sock, nil
}

// Path is the socket's path, which the agent's hooks name.
func (s *NoteSocket) Path() string { return s.path }

// SettingsPath is the private file beside the socket for the agent's
// merged settings, when they must be a file (pruned with the socket).
func (s *NoteSocket) SettingsPath() string { return settingsPath(s.path) }

// Serve answers each connection with h's note until the socket closes.
func (s *NoteSocket) Serve(h *HeadsUp) { s.serve(h) }

// Close stops serving and removes the socket.
func (s *NoteSocket) Close() { s.close() }

// WritePrivate writes data to a new file at path, 0600: whatever was there
// (a crashed run's file, a link) is removed first, and the file is created
// only if nothing took its place.
func WritePrivate(path string, data []byte) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err //nolint:wrapcheck // the caller says which file
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|noFollow, 0o600) //nolint:gosec // our own file in the private socket folder
	if err != nil {
		return err //nolint:wrapcheck // the caller says which file
	}
	_, werr := f.Write(data)
	return errors.Join(werr, f.Close())
}

// HoldSignals keeps SIGINT, SIGTERM and SIGHUP from ending the process
// (their default) until release: Launch handles them while the agent runs
// and its session is flushed, and after that they are ignored while the
// heads-up ends, which is bounded (the socket's last answer within
// hookWait, a poll cancelled, a small file saved).
func HoldSignals() (release func()) {
	held := make(chan os.Signal, 1) // never read: a held signal is dropped
	signal.Notify(held, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	return func() { signal.Stop(held) }
}
