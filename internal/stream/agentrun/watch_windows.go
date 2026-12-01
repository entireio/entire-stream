package agentrun

import "os/exec"

// On Windows the agent's job object kills it with the host: no watcher.

// SetWatchExec does nothing here (no watcher).
func SetWatchExec(func() *exec.Cmd) {}

func runWatcher(string) {}
