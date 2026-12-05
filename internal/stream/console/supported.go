package console

import (
	"fmt"
	"runtime"
)

// Supported is nil where the console can run: where its host can ask who
// connects to its socket (peerIsThisUser; canCheckPeer). Elsewhere --console
// is refused before the agent starts.
func Supported() error { return supportedOn(runtime.GOOS, canCheckPeer) }

func supportedOn(goos string, canCheck bool) error {
	if canCheck {
		return nil
	}
	return fmt.Errorf("--console isn't supported on %s yet: it can't check who connects to its socket", goos)
}
