//go:build windows

package agentguide

import (
	"io/fs"
	"os"

	"golang.org/x/sys/windows"
)

// linkCount is the number of hard links of name (in root), from the file's
// own information (GetFileInformationByHandle's NumberOfLinks): Windows'
// FileInfo doesn't carry it.
func linkCount(root *os.Root, name string, _ fs.FileInfo) (uint64, bool) {
	f, err := root.Open(name)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	var d windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &d); err != nil {
		return 0, false
	}
	return uint64(d.NumberOfLinks), true
}
