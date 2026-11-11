//go:build !windows

package droid

import (
	"path/filepath"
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

// droidCWD is the cwd Droid reports when launched in dir: process.cwd(),
// which has its links resolved (getcwd). It names Droid's session folder.
// dir is returned as is when it can't be resolved.
func droidCWD(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

// cutFolderPrefix is strings.CutPrefix: folder names compare byte for byte.
func cutFolderPrefix(name, prefix string) (string, bool) {
	return strings.CutPrefix(name, prefix)
}
