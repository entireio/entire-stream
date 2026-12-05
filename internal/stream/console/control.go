package console

import "github.com/entireio/entire-stream/internal/livestream"

// webModes are the permission modes the page may act in: the ones where
// the agent asks before what its own rules don't allow. Any other mode
// (bypass, or one this host doesn't know) is watch-only.
var webModes = map[string]bool{"default": true, "acceptEdits": true, "plan": true, "auto": true}

// webControl is whether the session's page may control the session, from
// the permission mode the agent's last turn reported, whether a turn has
// reported yet (turned: Claude reports no mode before its first turn; a
// turn that reported none is an unknown mode) and whether the host's poll
// of the page's commands has worked (polled). The page acts within the agent's own
// permissions, so only an allowed mode lets it; and only a host that takes
// the page's commands does, so until its first poll succeeds an allowed
// mode is not_supported. A mode's own reason wins.
func webControl(mode string, turned, polled bool) livestream.HostControl {
	switch {
	case !turned:
		return livestream.HostControl{Reason: livestream.ControlWaitingForMode}
	case mode == modeBypass:
		return livestream.HostControl{Reason: livestream.ControlBypass}
	case !webModes[mode]:
		return livestream.HostControl{Reason: livestream.ControlUnknownMode}
	case !polled:
		return livestream.HostControl{Reason: livestream.ControlNotSupported}
	}
	return livestream.HostControl{On: true}
}
