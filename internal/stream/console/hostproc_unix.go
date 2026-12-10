//go:build unix

package console

import (
	"os"
	"syscall"
)

// hostSignals are the signals that end a host: SIGTERM and SIGHUP (it has
// no terminal: someone sent them).
var hostSignals = []os.Signal{syscall.SIGTERM, syscall.SIGHUP}
