package agentrun

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

// A request is what `entire stream stop` asks the attach streaming a
// session to do, as the file `<session ID>.request` in the checkout's
// stream state (StreamsDir): "<run> <request>", run the attach's RunID from
// the session lock's record. The attach looks for it every requestPoll,
// removes it once read, and acts on it only if it names its own run: one
// left for an earlier attach of the session is dropped, so nothing has to
// be cleared at start (where a stop right after the claim would be lost).
// No process is signalled, so no pid has to be found, and it works the same
// on every system.
type request string

const (
	requestStop  request = "stop"  // stop at once, the stream left open (a second Ctrl-C)
	requestClose request = "close" // close the session's stream (a first Ctrl-C)
)

// requestPoll is how often Attach looks for a request.
const requestPoll = 500 * time.Millisecond

// requestName is session id's request file name; an ID that can't be a
// plain file name is refused.
func requestName(id string) (string, error) {
	if !logID.MatchString(id) {
		return "", fmt.Errorf("session ID %q can't name a request file", id)
	}
	return id + ".request", nil
}

// requestPath is session id's request file in the checkout repo.
func requestPath(repo, id string) (string, error) {
	name, err := requestName(id)
	return filepath.Join(repo, StreamsDir, name), err
}

// sendRequest writes request r for the attach of run streaming session id:
// whole (written aside, then renamed), never through a link (OpenStreams).
func sendRequest(repo, id, run string, r request) error {
	name, err := requestName(id)
	if err != nil {
		return err
	}
	root, err := OpenStreams(repo)
	if err != nil {
		return err
	}
	defer root.Close()
	tmp := name + ".tmp"
	if err := root.WriteFile(tmp, []byte(run+" "+string(r)+"\n"), 0o600); err != nil {
		return fmt.Errorf("write the stop request: %w", err)
	}
	if err := root.Rename(tmp, name); err != nil {
		_ = root.Remove(tmp) //nolint:errcheck // best effort
		return fmt.Errorf("write the stop request: %w", err)
	}
	return nil
}

// clearRequest removes the request left for session id by a stop that gave
// up waiting.
func clearRequest(repo, id string) {
	name, err := requestName(id)
	if err != nil {
		return
	}
	root, err := OpenStreams(repo)
	if err != nil {
		return
	}
	defer root.Close()
	_ = root.Remove(name) //nolint:errcheck // none is the usual case
}

// watchRequests looks for session id's request every `every` until ctx
// ends: closing closes at the first close request for run, stopping at the
// first stop request for run (after which it stops looking). Each request
// read is removed; one for another run is ignored.
func watchRequests(ctx context.Context, repo, id, run string, every time.Duration) (closing, stopping <-chan struct{}) {
	closeC, stopC := make(chan struct{}), make(chan struct{})
	name, err := requestName(id)
	if err != nil {
		return closeC, stopC
	}
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		closed := false
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			r, ok := readRequest(repo, name, run)
			switch {
			case !ok:
			case r == requestClose && !closed:
				closed = true
				close(closeC)
			case r == requestStop:
				close(stopC)
				return
			}
		}
	}()
	return closeC, stopC
}

// readRequest reads and removes the request file name, if any: ok only
// for a request for run.
func readRequest(repo, name, run string) (request, bool) {
	root, err := OpenStreams(repo)
	if err != nil {
		return "", false
	}
	defer root.Close()
	b, err := root.ReadFile(name)
	if err != nil {
		return "", false
	}
	_ = root.Remove(name) //nolint:errcheck // read: a second read of it does the same
	target, verb, found := strings.Cut(strings.TrimSpace(string(b)), " ")
	if !found || target != run {
		return "", false
	}
	return request(verb), true
}
