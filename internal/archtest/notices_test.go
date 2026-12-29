package archtest

import (
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"testing"
)

// A released binary has to come with the licenses of the code in it.
func TestNoticesMatchTheBinary(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("needs a POSIX shell")
	}
	if out, err := exec.CommandContext(t.Context(), "../../scripts/gen-notices.sh", "--check").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

func TestReleaseArchivesHaveTheNotices(t *testing.T) {
	t.Parallel()
	config, err := os.ReadFile("../../.goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`(?m)^    files: \[LICENSE\*, .*\bNOTICES\]$`).Match(config) {
		t.Error(".goreleaser.yaml: archives don't pack LICENSE and NOTICES")
	}
}
