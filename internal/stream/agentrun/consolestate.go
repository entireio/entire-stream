package agentrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"sync"

	"github.com/entireio/entire-stream/internal/livestream"
)

// ConsoleDir holds a console session's state: <id>.json.
const ConsoleDir = StateDir + "/console"

// consoleState is what a console host keeps across restarts.
type consoleState struct {
	LastSeq int64  `json:"lastSeq"`       // the last web prompt written to the agent
	PID     int    `json:"pid,omitempty"` // the host's
	Machine string `json:"machine,omitempty"`
	Running bool   `json:"running"`          // false once the host ended cleanly
	Socket  string `json:"socket,omitempty"` // PR 2: where its terminals connect
}

func readConsoleState(repo, id string) (consoleState, error) {
	var st consoleState
	dir, err := openStateDir(repo, ConsoleDir)
	if err != nil {
		return st, err
	}
	defer dir.Close()
	data, err := dir.ReadFile(id + ".json")
	if errors.Is(err, fs.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, fmt.Errorf("read the console state: %w", err)
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return st, fmt.Errorf("read the console state: %w", err)
	}
	return st, nil
}

// consoleStateMu serializes the console state's read-modify-writes: the
// deliverer saves seqs while the host's loop saves the running flag.
var consoleStateMu sync.Mutex

// updateConsoleState changes id's state with change and saves it.
func updateConsoleState(repo, id string, change func(*consoleState)) error {
	consoleStateMu.Lock()
	defer consoleStateMu.Unlock()
	st, err := readConsoleState(repo, id)
	if err != nil {
		return err
	}
	change(&st)
	return writeConsoleState(repo, id, st)
}

// writeConsoleState replaces id's state durably: written, synced, renamed.
func writeConsoleState(repo, id string, st consoleState) error {
	dir, err := openStateDir(repo, ConsoleDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("encode the console state: %w", err)
	}
	tmp := id + ".json.tmp"
	f, err := dir.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write the console state: %w", err)
	}
	_, werr := f.Write(data)
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return fmt.Errorf("write the console state: %w", err)
	}
	if err := dir.Rename(tmp, id+".json"); err != nil {
		return fmt.Errorf("write the console state: %w", err)
	}
	return nil
}

// acker is the ack call (a *livestream.Client).
type acker interface {
	Ack(ctx context.Context, id string, seq int64) error
}

type ackFunc func(ctx context.Context, id string, seq int64) error

func (f ackFunc) Ack(ctx context.Context, id string, seq int64) error { return f(ctx, id, seq) }

// deliverer delivers web prompts exactly once, in arrival order: ack,
// save, write. Its methods run on one goroutine.
type deliverer struct {
	repo, id string
	api      acker
	write    func(seq int64, text string) // hands the prompt to the host's loop, which writes it at once
	report   func(string)
	expired  func()         // the login expired (an ack's 401 or 403): the host's login-expired state
	last     int64          // the saved seq
	seen     map[int64]bool // seqs handled by this process
	loaded   bool
}

func newDeliverer(repo, id string, api acker, write func(int64, string), report func(string), expired func()) *deliverer {
	return &deliverer{repo: repo, id: id, api: api, write: write, report: report, expired: expired, seen: map[int64]bool{}}
}

func (d *deliverer) deliver(ctx context.Context, p livestream.ConsoleCommand) {
	if !d.loaded {
		st, err := readConsoleState(d.repo, d.id)
		if err != nil {
			d.report(fmt.Sprintf("console: %v; prompts already written may be written again", err))
		}
		d.last, d.loaded = st.LastSeq, true
	}
	if p.Seq <= d.last || d.seen[p.Seq] {
		return // written before (a snapshot after a reconnect or a restart)
	}
	d.seen[p.Seq] = true
	var retry backoff
	said := false
	for {
		err := d.api.Ack(ctx, d.id, p.Seq)
		if err == nil {
			break
		}
		switch {
		case ackLoginExpired(err):
			if !said { // the host retries the login; this ack waits for it
				said = true
				d.expired()
			}
		case ackRefused(err):
			d.report(fmt.Sprintf("console: web prompt %d refused (%v); dropped", p.Seq, err))
			return
		}
		if !retry.wait(ctx) {
			return
		}
	}
	if err := updateConsoleState(d.repo, d.id, func(st *consoleState) { st.LastSeq = p.Seq }); err != nil {
		// Unsaved, the prompt could be written twice after a crash: don't
		// write it (the page shows it sent; the transcript shows it never
		// arrived, as for a crash).
		d.report(fmt.Sprintf("console: web prompt %d not written: %v", p.Seq, err))
		return
	}
	d.last = p.Seq
	d.write(p.Seq, p.Text)
}

// ackLoginExpired is an ack refused for the login (a 401 a token refresh
// didn't fix, or a 403), not for the prompt: retried once it works.
func ackLoginExpired(err error) bool {
	if errors.Is(err, livestream.ErrUnauthorized) {
		return true
	}
	re, ok := errors.AsType[*livestream.ReadError](err)
	return ok && (re.StatusCode == http.StatusUnauthorized || re.StatusCode == http.StatusForbidden)
}

// ackRefused is the server's refusal of the prompt itself, which retrying
// won't change: cancelled (409), gone with its session (a 404 but a
// session not open yet, which is retried), invalid (400, 422). Any other
// 4xx (408, 429) and the network are retried.
func ackRefused(err error) bool {
	re, ok := errors.AsType[*livestream.ReadError](err)
	if !ok {
		return false
	}
	switch re.StatusCode {
	case http.StatusConflict, http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusGone:
		return true
	case http.StatusNotFound:
		return re.Code != codeNoLiveSession
	}
	return false
}
