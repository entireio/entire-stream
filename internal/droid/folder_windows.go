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
// dir (as droidCWD reports it), read from Droid 1.5.0's Windows build
// (getSessionsDirectory), which differs from its other builds: "-", then dir
// without trailing \ or /, a leading drive's colon dropped and each run of
// \ or / as one -, so C:\Users\me\repo is -C-Users-me-repo. Other
// characters stay.
func folderName(dir string) string {
	dir = drive.ReplaceAllString(strings.TrimRight(dir, `\/`), "$1")
	return "-" + separators.ReplaceAllString(dir, "-")
}

// droidCWD is the cwd Droid reports when launched in dir: on Windows,
// process.cwd() is GetCurrentDirectory, the path as the shell entered it,
// with links, junctions, subst drives and 8.3 short names left as they are,
// which is also what os.Getwd reports to entire-stream. So it is dir itself,
// unlike filepath.EvalSymlinks(dir), which expands short names and follows
// links.
func droidCWD(dir string) string {
	return dir
}

// cutFolderPrefix is strings.CutPrefix ignoring case, as NTFS does: Droid
// names the folder after the cwd as typed (cd c:\users\me\repo gives
// -c-users-me-repo), and later runs typed C:\Users\me\repo write into that
// same folder, while git reports the checkout as C:/Users/me/repo.
func cutFolderPrefix(name, prefix string) (string, bool) {
	if len(name) < len(prefix) || !strings.EqualFold(name[:len(prefix)], prefix) {
		return name, false
	}
	return name[len(prefix):], true
}
