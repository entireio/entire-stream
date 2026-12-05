//go:build !unix

package agentrun

// readyPipe is never there: StreamOwn runs on unix only.
func readyPipe() bool { return false }

// keepReadyPipe has nothing to do: StreamOwn runs on unix only.
func keepReadyPipe() {}
