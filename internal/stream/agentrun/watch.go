package agentrun

import "os"

// The console's watcher: a tiny process the host starts beside the agent,
// which outlives the host. When the host dies (killed: no End), it stops
// the agent's process group within about a second, where the agent itself
// would finish its current tool first (Claude ends on its stdin's EOF only
// once its turn is done). It ends by itself once the agent's group is
// gone, as at a normal end.

// WatchEnv makes a process the watcher: "<host pid> <agent's pgid>".
const WatchEnv = "ENTIRE_STREAM_CONSOLE_WATCH"

// RunWatcherIfAsked runs the watcher, and reports true, when this process
// is one (WatchEnv): entire stream's entry calls it first.
func RunWatcherIfAsked() bool {
	spec, ok := os.LookupEnv(WatchEnv)
	if !ok {
		return false
	}
	runWatcher(spec)
	return true
}
