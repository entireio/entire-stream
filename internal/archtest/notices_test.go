package archtest

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// A released binary has to come with the licenses of the code in it: a release
// writes them to NOTICES and packs that.
func TestReleaseArchivesHaveTheNotices(t *testing.T) {
	t.Parallel()
	config, err := os.ReadFile("../../.goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{`    - scripts/gen-notices\.sh`, `    files: \[LICENSE\*, .*\bNOTICES\]`} {
		if !regexp.MustCompile(`(?m)^` + line + `$`).Match(config) {
			t.Errorf(".goreleaser.yaml has no line %s", line)
		}
	}
	if runtime.GOOS == "windows" {
		t.Skip("needs a POSIX shell")
	}
	file := filepath.Join(t.TempDir(), "NOTICES")
	if out, err := exec.CommandContext(t.Context(), "../../scripts/gen-notices.sh", file).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	notices, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Go standard library", "modernc.org/sqlite"} {
		if !strings.Contains(string(notices), "\n"+name) {
			t.Errorf("NOTICES has no license of %s", name)
		}
	}
}
