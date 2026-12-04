package agentrun

import "errors"

// Why WindowPID found no window to watch.
var (
	// ErrNoWindow: no window of the agent is open in the folder.
	ErrNoWindow = errors.New("no window of it is open in this folder")
	// ErrSeveralWindows: more than one is, and nothing tells which runs the
	// session.
	ErrSeveralWindows = errors.New("several windows of it are open in this folder")
)
