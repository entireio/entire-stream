//nolint:goconst // the modes' names, as Claude reports them
package console

import (
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The page may act only in a mode that asks (an allowlist) and only once
// the host's poll of the page's commands has worked; before any turn it
// waits for a mode; bypass and any other mode are watch-only, the mode's
// reason winning over not_supported.
func TestWebControl(t *testing.T) {
	t.Parallel()
	on := livestream.HostControl{On: true}
	off := func(reason string) livestream.HostControl { return livestream.HostControl{Reason: reason} }
	for _, tc := range []struct {
		mode           string
		turned, polled bool
		want           livestream.HostControl
	}{
		{"", false, false, off(livestream.ControlWaitingForMode)},
		{"", false, true, off(livestream.ControlWaitingForMode)},
		{"", true, true, off(livestream.ControlUnknownMode)}, // a turn that reported no mode
		{testMode, true, false, off(livestream.ControlNotSupported)},
		{testMode, true, true, on},
		{"acceptEdits", true, true, on},
		{"plan", true, true, on},
		{"auto", true, true, on},
		{modeBypass, true, true, off(livestream.ControlBypass)},
		{modeBypass, true, false, off(livestream.ControlBypass)},
		{"dontAsk", true, true, off(livestream.ControlUnknownMode)},
		{"Default", true, true, off(livestream.ControlUnknownMode)}, // exact names only
	} {
		if got := webControl(tc.mode, tc.turned, tc.polled); got != tc.want {
			t.Errorf("webControl(%q, %v, %v) = %+v, want %+v", tc.mode, tc.turned, tc.polled, got, tc.want)
		}
	}
}
