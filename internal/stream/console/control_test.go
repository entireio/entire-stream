//nolint:goconst // the modes' names, as Claude reports them
package console

import (
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The page may act only while the host's poll of the page's commands
// works (else not_supported, whatever the mode: End too needs a host that
// takes it) and only in a mode that asks (an allowlist); before any turn
// it waits for a mode; bypass and any other mode are watch-only.
func TestWebControl(t *testing.T) {
	t.Parallel()
	on := livestream.HostControl{On: true}
	off := func(reason string) livestream.HostControl { return livestream.HostControl{Reason: reason} }
	for _, tc := range []struct {
		polling bool
		mode    string
		turned  bool
		want    livestream.HostControl
	}{
		{false, "", false, off(livestream.ControlNotSupported)},
		{false, testMode, true, off(livestream.ControlNotSupported)},
		{false, modeBypass, true, off(livestream.ControlNotSupported)}, // End refused too: nothing would take it
		{true, "", false, off(livestream.ControlWaitingForMode)},
		{true, "", true, off(livestream.ControlUnknownMode)}, // a turn that reported no mode
		{true, testMode, true, on},
		{true, "acceptEdits", true, on},
		{true, "plan", true, on},
		{true, "auto", true, on},
		{true, modeBypass, true, off(livestream.ControlBypass)},
		{true, testOddMode, true, off(livestream.ControlUnknownMode)},
		{true, "Default", true, off(livestream.ControlUnknownMode)}, // exact names only
	} {
		if got := webControl(tc.polling, tc.mode, tc.turned); got != tc.want {
			t.Errorf("webControl(%v, %q, %v) = %+v, want %+v", tc.polling, tc.mode, tc.turned, got, tc.want)
		}
	}
}
