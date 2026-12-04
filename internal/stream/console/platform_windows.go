//go:build windows

package console

import (
	"errors"
	"net"
	"os"
	"os/exec"
)

// The console on Windows comes with its owner checks (an owner-only ACL on
// the per-user folder and the socket, the peer's SID) and a job object for
// the agent; until then --console refuses to start here.

var errNoWindows = errors.New("the console isn't available on Windows yet")

// errSocketHeld is a socket another host of the session holds.
var errSocketHeld = errors.New("a host of this session already listens here")

var hostSignals = []os.Signal{os.Interrupt}

// resizeSignals: none on Windows.
var resizeSignals []os.Signal

func runDir() (string, error)                    { return "", errNoWindows }
func existingRunDir() (string, error)            { return "", errNoWindows }
func socketHeld(string) bool                     { return false }
func restrictSocket(string) error                { return errNoWindows }
func peerIsThisUser(net.Conn) error              { return errNoWindows }
func claimSocket(string) (func(), error)         { return nil, errNoWindows }
func detach(*exec.Cmd)                           {}
func terminateHost(*os.Process) error            { return errors.ErrUnsupported }
func StartAgent(*exec.Cmd) (<-chan error, error) { return nil, errNoWindows }
func StopAgent(p *os.Process) error              { return p.Kill() } //nolint:wrapcheck // the driver says what failed
func KillAgent(p *os.Process) error              { return p.Kill() } //nolint:wrapcheck // as above

func nobodyListens(error) bool { return false }
func processRunning(int) bool  { return false }
func runWatcher(string)        {}
