package console

import "github.com/entireio/entire-stream/internal/livestream"

// webModes are the permission modes the page may act in: the ones where
// the agent asks before what its own rules don't allow. Any other mode
// (bypass, or one this host doesn't know) is watch-only.
var webModes = map[string]bool{"default": true, "acceptEdits": true, "plan": true, "auto": true}

// webControl is whether the session's page may control the session, from
// whether the host's poll of the page's commands works now (polling: its
// last poll had a 200), the permission mode the agent's last turn reported
// and whether a turn has reported yet (turned: Claude reports no mode
// before its first turn; a turn that reported none is an unknown mode).
// Only a host that takes the page's commands lets the page act, End
// included, so while its poll doesn't work (before the first 200, or since
// a failure) control is not_supported whatever the mode. While it works,
// the page acts within the agent's own permissions: only an allowed mode
// lets it.
func webControl(polling bool, mode string, turned bool) livestream.HostControl {
	switch {
	case !polling:
		return livestream.HostControl{Reason: livestream.ControlNotSupported}
	case !turned:
		return livestream.HostControl{Reason: livestream.ControlWaitingForMode}
	case mode == modeBypass:
		return livestream.HostControl{Reason: livestream.ControlBypass}
	case !webModes[mode]:
		return livestream.HostControl{Reason: livestream.ControlUnknownMode}
	}
	return livestream.HostControl{On: true}
}
