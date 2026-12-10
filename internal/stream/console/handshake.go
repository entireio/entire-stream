package console

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// hostFinishWait bounds the wait for a host whose session ended: the
// transcript's last lines and close, the last calls to entire-api.
const hostFinishWait = 30 * time.Second

// The handshake lines the host writes on its stdout.
const (
	hsReady  = "ready "  // the socket; the handshake ends
	hsFailed = "failed " // a refusal before the agent started (a Failure, as JSON); the handshake ends
	hsError  = "error "  // any other error before it started; the handshake ends
	hsNotice = "notice " // a line for the terminal while it waits
)

// attachedByte, written to the host's stdin, says a terminal attached: the
// host no longer ends when the pipe closes.
const attachedByte = 'a'

// handshake is the host's side: its stdout until it says ready, failed or
// error; notices may come before.
type handshake struct {
	mu sync.Mutex
	w  io.WriteCloser
}

func (hs *handshake) write(kind, text string, last bool) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	if hs.w == nil {
		return
	}
	_, _ = io.WriteString(hs.w, kind+strings.ReplaceAll(text, "\n", " ")+"\n") //nolint:errcheck // a command gone sees no host
	if last {
		_ = hs.w.Close()
		hs.w = nil
	}
}

func (hs *handshake) ready(socket string) { hs.write(hsReady, socket, true) }
func (hs *handshake) fail(err error)      { hs.write(hsError, err.Error(), true) }
func (hs *handshake) notice(text string)  { hs.write(hsNotice, text, false) }

func (hs *handshake) refuse(f Failure) {
	data, err := json.Marshal(f)
	if err != nil {
		hs.fail(fmt.Errorf("refused: %s", f.Kind))
		return
	}
	hs.write(hsFailed, string(data), true)
}
