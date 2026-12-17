//go:build !unix

package agentrun

import "io"

// EndOnEOFFront has nothing to do where there is no process group to leave:
// attach runs as it is.
func EndOnEOFFront(io.Reader, io.Writer, io.Writer) (bool, error) { return false, nil }
