package agentrun

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// The --end-on-stdin-eof front (EndOnEOFFront) starts a launcher, which
// starts the worker and exits: endLaunchEnv marks the launcher and
// endWorkerEnv the worker, the same command as the front.
const (
	endLaunchEnv = "ENTIRE_STREAM_ATTACH_END_LAUNCH"
	endWorkerEnv = "ENTIRE_STREAM_ATTACH_END_WORKER"
)

// The worker's two pipes to the front: fd 3 the front's (its EOF is the
// front gone), fd 4 its own report (its pid, then its exit code; its EOF is
// the worker gone).
const (
	endFrontFD  = 3
	endReportFD = 4
)

// endDeadline bounds the close after stdin's end: past it the worker stops
// at once, the stream left open, so it never lingers long after its host.
// A variable for tests.
var endDeadline = 15 * time.Second

// isEndWorker is read once, at the first ask: the worker unsets the marker
// then (endWorkerStart), so the processes it starts don't carry it.
var isEndWorker = sync.OnceValue(func() bool { return os.Getenv(endWorkerEnv) == "1" })

// IsEndWorker reports whether this process is the worker of an
// --end-on-stdin-eof front.
func IsEndWorker() bool { return isEndWorker() }

// The worker's two pipes, each wrapped once and kept: a wrapping file that
// is collected closes its descriptor, which would read as the other side's
// death.
var (
	endFront  = sync.OnceValue(func() *os.File { return os.NewFile(endFrontFD, "the --end-on-stdin-eof front") })
	endReport = sync.OnceValue(func() *os.File { return os.NewFile(endReportFD, "the --end-on-stdin-eof report") })
)

// endWorkerFront is the worker's end of the front's pipe, nil when this
// process is no front's worker.
func endWorkerFront() *os.File {
	if !IsEndWorker() {
		return nil
	}
	return endFront()
}

// EndWorkerDone reports the worker's exit to its front: 0 for err nil or a
// cancellation, an *ExitCodeError's code, 1 for any other error (which the
// worker prints itself, on the stderr it shares with the front). A process
// that is no front's worker reports nothing.
func EndWorkerDone(err error) {
	if !IsEndWorker() {
		return
	}
	code := 0
	var exit *ExitCodeError
	switch {
	case err == nil, errors.Is(err, context.Canceled):
	case errors.As(err, &exit):
		code = exit.Code
	default:
		code = 1
	}
	fmt.Fprintf(endReport(), "exit %d\n", code)
}
