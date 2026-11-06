//go:build !windows

package droid

import (
	"regexp"
	"strings"
)

var slashes = regexp.MustCompile(`/+`)

// folderName is Droid's name for the session folder of working directory
// dir (its links resolved), read from its binaries (0.243, and 1.5.0's
// macOS build): "-", then dir without leading and trailing slashes and with
// each run of slashes as one -. Other characters stay.
func folderName(dir string) string {
	return "-" + slashes.ReplaceAllString(strings.Trim(dir, "/"), "-")
}
