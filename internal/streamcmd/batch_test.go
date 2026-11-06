package streamcmd

import (
	"strings"
	"testing"
)

const npmPi = `C:\npm\pi.cmd`

func TestBatchFile(t *testing.T) {
	t.Parallel()
	for bin, want := range map[string]bool{
		npmPi: true, `C:\x\CURSOR-AGENT.CMD`: true, `a.Bat`: true,
		`C:\x\claude.exe`: false, "/usr/bin/pi": false, `C:\x.cmd\pi`: false,
	} {
		if got := batchFile(bin); got != want {
			t.Errorf("batchFile(%q) = %v, want %v", bin, got, want)
		}
	}
}

// Every argument is quoted, so & | < > ( ) ^ stay inside quotes, and
// trailing backslashes are doubled.
func TestBatchCommandLineQuotesEveryArgument(t *testing.T) {
	t.Parallel()
	got, err := batchCommandLine(`C:\R&D\pi.cmd`, []string{"review the & echo x", "a|b", "", `C:\dir\`, `a\b`, "<x> (y) ^z\tw"})
	if err != nil {
		t.Fatal(err)
	}
	want := `cmd.exe /d /e:on /v:off /s /c ""C:\R&D\pi.cmd" "review the & echo x" "a|b" "" "C:\dir\\" "a\b" "<x> (y) ^z` + "\t" + `w""`
	if got != want {
		t.Fatalf("batchCommandLine =\n%s\nwant\n%s", got, want)
	}
}

// What cmd.exe would change even inside quotes is refused, naming the
// argument, before anything runs.
func TestBatchCommandLineRefusesWhatCmdRewrites(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		bin  string
		args []string
		what string
	}{
		{npmPi, []string{"ok", `review the "quote & echo INJECTED`}, `argument 2 has "\""`},
		{npmPi, []string{"%USERNAME%"}, `argument 1 has "%"`},
		{`C:\x\cursor-agent.cmd`, []string{"Fix it!"}, `argument 1 has "!"`},
		{npmPi, []string{"two\nlines"}, `argument 1 has "\n"`},
		{npmPi, []string{"cr\r"}, `argument 1 has "\r"`},
		{`C:\100%\pi.cmd`, nil, `path has "%"`},
	} {
		_, err := batchCommandLine(tt.bin, tt.args)
		if err == nil || !strings.Contains(err.Error(), tt.what) || !strings.Contains(err.Error(), "cmd.exe") {
			t.Errorf("batchCommandLine(%q, %q) = %v, want an error saying %s", tt.bin, tt.args, err, tt.what)
		}
	}
}
