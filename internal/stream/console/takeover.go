package console

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// A crash takeover: this machine's previous host of the session died (its
// socket's lock was free, and its socket or registry entry was left:
// hostRanHere), but entire-api still has it online until 45 s after its
// last post. The new host keeps registering until the server marks the old
// one offline, and its terminal says why it waits, once.
const (
	takeoverWait   = 60 * time.Second // past entire-api's 45 s
	probeWait      = 2 * time.Second  // a live host's socket answers in this
	noticeTakeover = "waiting for the previous host (crashed) to time out"
)

// claimSession is the host's first registration. A refusal as running on
// this machine's name is waited out (takeover) only when this machine's
// previous host of the session is known to be dead (ranHere: it left its
// socket or registry entry, and nothing answers there); otherwise it is
// another machine of the same name, refused at once. notice tells the
// terminal why it waits.
func claimSession(ctx context.Context, api hostAPI, c clock, delay func(n int) time.Duration, limit time.Time, sessionID string,
	r livestream.HostRegister, ranHere bool, notice func(string)) (registered bool, f *Failure, err error) {
	registered, f, err = firstRegister(ctx, api, sessionID, r)
	if !ranHere || f == nil || f.Kind != FailAlreadyRunning || f.Machine != r.Machine {
		return registered, f, err
	}
	notice(noticeTakeover)
	return takeover(ctx, api, c, delay, limit, sessionID, r)
}

// takeover registers r until entire-api takes it: registered as
// firstRegister says, or the refusal still standing after takeoverWait or at
// limit (the command's wait for its host's handshake, less a margin), the
// last wait and the last registration cut to fit.
func takeover(ctx context.Context, api hostAPI, c clock, delay func(n int) time.Duration, limit time.Time, sessionID string,
	r livestream.HostRegister) (registered bool, f *Failure, err error) {
	deadline := c.Now().Add(takeoverWait)
	if limit.Before(deadline) {
		deadline = limit
	}
	for n := 1; ; n++ {
		select {
		case <-ctx.Done():
			return false, nil, fmt.Errorf("wait for the previous host: %w", ctx.Err())
		case <-c.After(max(min(delay(n), deadline.Sub(c.Now())), 0)):
		}
		attempt, cancel := context.WithTimeout(ctx, max(deadline.Sub(c.Now()), time.Second))
		registered, f, err = firstRegister(attempt, api, sessionID, r)
		cancel()
		if f == nil || f.Kind != FailAlreadyRunning || f.Machine != r.Machine || !c.Now().Before(deadline) {
			return registered, f, err
		}
	}
}

// answers reports whether a host listens at socket: a live host of the
// session on this machine (it holds the socket's lock).
func answers(ctx context.Context, socket string) bool {
	ctx, cancel := context.WithTimeout(ctx, probeWait)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
