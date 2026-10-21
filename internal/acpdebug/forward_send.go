// TEMPORARY STOPGAP until the real CLI sender exists: see forward.go.

package acpdebug

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Sender bounds. entire-api takes at most 500 events and 4 MiB per POST.
const (
	maxPostEvents   = 500
	maxPostBytes    = 3 << 20
	maxQueuedBytes  = 32 << 20 // entire-api's per-session cap; more can never be stored
	maxResends      = 5        // resends of one batch the server keeps not acking
	maxRetryBackoff = 10 * time.Second
)

// liveSender posts one stream's events to entire-api's v0 ingest, in order,
// from its own goroutine. It keeps every unacked event in memory: entire-api
// acks the highest contiguous seq it stores and ignores events at or below
// it, so resending from the ack is always safe. Network errors and 5xx are
// retried with backoff; a 409 seq_gap resends from the server's ack; any
// other refusal is logged once and ends the stream.
type liveSender struct {
	client *http.Client
	url    string
	token  string
	delay  time.Duration // batching window after a change
	logf   func(format string, args ...any)
	// onFail is told, once, why the stream stopped; auth is set when
	// entire-api refused the credential itself (not just this session).
	onFail func(why string, auth bool)

	mu      sync.Mutex
	pending []json.RawMessage // unacked events; pending[0] has seq ack+1
	bytes   int
	ack     int64
	failed  bool
	closing bool // the last event is queued: return once it is acked
	wake    chan struct{}
}

// ackBody is entire-api's answer to a POST: 200 {ack}, or 409 {ack, code}.
type ackBody struct {
	Ack  int64  `json:"ack"`
	Code string `json:"code"`
}

func newLiveSender(client *http.Client, url, token string, delay time.Duration, logf func(string, ...any), onFail func(why string, auth bool)) *liveSender {
	return &liveSender{client: client, url: url, token: token, delay: delay, logf: logf, onFail: onFail, wake: make(chan struct{}, 1)}
}

// enqueue adds events (already numbered, gaplessly after the last) and wakes
// the sender. last marks the stream's final event (session.close).
func (s *liveSender) enqueue(last bool, events ...json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return
	}
	for _, e := range events {
		s.pending = append(s.pending, e)
		s.bytes += len(e)
	}
	s.closing = s.closing || last
	if s.bytes > maxQueuedBytes {
		s.failLocked(fmt.Sprintf("over %d MiB unacked", maxQueuedBytes>>20), false)
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *liveSender) failLocked(why string, auth bool) {
	s.failed, s.pending, s.bytes = true, nil, 0
	s.onFail(why, auth)
	// Wake run, so it sees the failure and returns: a failure in enqueue
	// sends no other wake-up.
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// run sends until ctx ends or the stream's last event is acked; then it makes
// one last attempt bounded by finalTimeout, for the session.close a shutdown
// queues.
func (s *liveSender) run(ctx context.Context, finalTimeout time.Duration) {
	for {
		select {
		case <-ctx.Done():
			final, cancel := context.WithTimeout(context.Background(), finalTimeout)
			s.flush(final)
			cancel()
			return
		case <-s.wake:
		}
		t := time.NewTimer(s.delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
		if s.flush(ctx) {
			return
		}
	}
}

// flush posts pending events until all are acked, the stream fails, or ctx
// ends. It reports whether the sender is done for good.
func (s *liveSender) flush(ctx context.Context) bool {
	backoff, resends := 500*time.Millisecond, 0
	for {
		s.mu.Lock()
		if s.failed {
			s.mu.Unlock()
			return true
		}
		if len(s.pending) == 0 {
			done := s.closing
			s.mu.Unlock()
			return done
		}
		batch, from := postBatch(s.pending), s.ack
		s.mu.Unlock()

		status, ack, code, raw, err := s.post(ctx, batch)
		last := from + int64(len(batch))
		switch {
		case err != nil || status >= 500 || status == http.StatusTooManyRequests:
			if ctx.Err() != nil {
				return false
			}
			if err == nil {
				err = fmt.Errorf("HTTP %d %s", status, oneLine(preview(string(raw))))
			}
			s.logf("POST failed, retrying in %s: %v", backoff, err)
			t := time.NewTimer(backoff)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return false
			}
			backoff = min(2*backoff, maxRetryBackoff)
			continue
		case (status == http.StatusOK || (status == http.StatusConflict && code == "seq_gap")) && ack >= from && ack <= last:
			if ack == from {
				if resends++; resends > maxResends {
					s.mu.Lock()
					s.failLocked(fmt.Sprintf("seq %d still unacked after %d resends", from+1, maxResends), false)
					s.mu.Unlock()
					return true
				}
			} else {
				resends = 0
			}
			backoff = 500 * time.Millisecond
			s.mu.Lock()
			for range ack - s.ack {
				s.bytes -= len(s.pending[0])
				s.pending = s.pending[1:]
			}
			s.ack = ack
			s.mu.Unlock()
		default:
			s.mu.Lock()
			// 401, or a 403 other than this session belonging to someone
			// else, is about the token: no session can be forwarded.
			auth := status == http.StatusUnauthorized || (status == http.StatusForbidden && code != "not_stream_owner")
			s.failLocked(fmt.Sprintf("HTTP %d %s", status, oneLine(preview(string(raw)))), auth)
			s.mu.Unlock()
			return true
		}
	}
}

// postBatch is the longest prefix of pending that fits one POST.
func postBatch(pending []json.RawMessage) []json.RawMessage {
	n, size := 0, 0
	for n < len(pending) && n < maxPostEvents {
		if n > 0 && size+len(pending[n]) > maxPostBytes {
			break
		}
		size += len(pending[n]) + 1
		n++
	}
	return append([]json.RawMessage(nil), pending[:n]...)
}

func (s *liveSender) post(ctx context.Context, events []json.RawMessage) (status int, ack int64, code string, raw []byte, err error) {
	payload, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		return 0, 0, "", nil, fmt.Errorf("encode events: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(payload))
	if err != nil {
		return 0, 0, "", nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, 0, "", nil, fmt.Errorf("POST: %w", err)
	}
	defer resp.Body.Close()
	raw, err = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, 0, "", nil, fmt.Errorf("read response: %w", err)
	}
	var body ackBody
	if json.Unmarshal(raw, &body) != nil {
		body = ackBody{Ack: -1}
	}
	return resp.StatusCode, body.Ack, body.Code, raw, nil
}

// crockford is ULID's base32 alphabet.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// newULID returns a ULID for t: 48 bits of Unix milliseconds, then 80 bits
// read from entropy, as 26 Crockford base32 characters. entire-api takes one
// as the stream id; a later one replaces the session's stream.
func newULID(t time.Time, entropy io.Reader) (string, error) {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(t.UnixMilli())<<16)
	if _, err := io.ReadFull(entropy, b[6:]); err != nil {
		return "", fmt.Errorf("ulid entropy: %w", err)
	}
	hi, lo := binary.BigEndian.Uint64(b[:8]), binary.BigEndian.Uint64(b[8:])
	var out [26]byte
	for i := 25; i >= 0; i-- {
		out[i] = crockford[lo&31]
		lo = lo>>5 | hi<<59
		hi >>= 5
	}
	return string(out[:]), nil
}
