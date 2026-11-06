package droid

import (
	"regexp"
	"strings"
)

var (
	separators = regexp.MustCompile(`[\\/]+`)
	drive      = regexp.MustCompile(`^([A-Za-z]):`)
)

// folderName is Droid's name for the session folder of working directory
// dir (its links resolved), read from Droid 1.5.0's Windows build
// (getSessionsDirectory), which differs from its other builds: "-", then dir
// without trailing \ or /, a leading drive's colon dropped and each run of
// \ or / as one -, so C:\Users\me\repo is -C-Users-me-repo. Other
// characters stay.
func folderName(dir string) string {
	dir = drive.ReplaceAllString(strings.TrimRight(dir, `\/`), "$1")
	return "-" + separators.ReplaceAllString(dir, "-")
}
