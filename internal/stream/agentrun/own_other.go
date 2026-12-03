//go:build !unix

package agentrun

// keepReadyPipe has nothing to do: StreamOwn runs on unix only.
func keepReadyPipe() {}
