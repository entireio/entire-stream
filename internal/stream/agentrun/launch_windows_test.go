package agentrun

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const dumpArgsEnv = "STREAMCMD_TEST_DUMP_ARGS"

// TestDumpArgsHelper is the program a test launcher wraps: run as
// `<test binary> -test.run=TestDumpArgsHelper -- args...`, it writes args to
// the file dumpArgsEnv names.
func TestDumpArgsHelper(t *testing.T) {
	out := os.Getenv(dumpArgsEnv)
	if out == "" {
		t.Skip("run by TestBatchAgentGetsItsArguments")
	}
	i := slices.Index(os.Args, "--")
	data, err := json.Marshal(os.Args[i+1:])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A batch file agent, forwarding %* like pi.cmd and with delayed expansion
// like cursor-agent.cmd, in a folder whose name has %, gets each argument
// unchanged: cmd.exe neither splits, expands nor runs any part of it.
func TestBatchAgentGetsItsArguments(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "args.json")
	injected := filepath.Join(dir, "injected")
	launchers := filepath.Join(dir, "p%PATH%q 100%")
	if err := os.Mkdir(launchers, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, launcher := range []struct{ name, setup string }{
		{"pi.cmd", ""},
		{"cursor-agent.cmd", "setlocal enabledelayedexpansion\r\n"},
	} {
		bat := filepath.Join(launchers, launcher.name)
		body := "@echo off\r\n" + launcher.setup + `"` + exe + `" -test.run=TestDumpArgsHelper -- %*` + "\r\n"
		if err := os.WriteFile(bat, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(dumpArgsEnv, out)
		args := []string{"review the & echo x > " + injected, "a|b", "<in> (x) ^caret", `C:\dir\`, "", "two  spaces\ttab", "ünïcode", "fix 100% of tests", "%PATH%", "a%%b", "%cd:~,%", "50%%"}
		cmd := exec.CommandContext(t.Context(), bat, args...)
		if err := prepareAgent(cmd); err != nil {
			t.Fatal(err)
		}
		if b, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", launcher.name, err, b)
		}
		data, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		if err := json.Unmarshal(data, &got); err != nil || !slices.Equal(got, args) {
			t.Fatalf("%s: the agent got %q (%v), want %q", launcher.name, got, err, args)
		}
		if _, err := os.Stat(injected); err == nil {
			t.Fatalf("%s: cmd.exe ran part of an argument", launcher.name)
		}
	}
}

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

// Every argument is quoted, so & | < > ( ) ^ stay inside quotes, each % is
// written as %%cd:~,%, and trailing backslashes are doubled.
func TestBatchCommandLineQuotesEveryArgument(t *testing.T) {
	t.Parallel()
	got, err := batchCommandLine(`C:\R&D 100%\pi.cmd`, []string{"review the & echo x", "a|b", "", `C:\dir\`, `a\b`, "<x> (y) ^z\tw", "%PATH%"})
	if err != nil {
		t.Fatal(err)
	}
	want := `cmd.exe /d /e:on /v:off /s /c ""C:\R&D 100%%cd:~,%\pi.cmd" "review the & echo x" "a|b" "" "C:\dir\\" "a\b" "<x> (y) ^z` + "\t" + `w" "%%cd:~,%PATH%%cd:~,%""`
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
		{`C:\x\cursor-agent.cmd`, []string{"Fix it!"}, `argument 1 has "!": a launcher that enables delayed expansion`},
		{`C:\wow!\cursor-agent.cmd`, nil, `path has "!"`},
		{npmPi, []string{"two\nlines"}, `argument 1 has "\n"`},
		{npmPi, []string{"cr\r"}, `argument 1 has "\r"`},
	} {
		_, err := batchCommandLine(tt.bin, tt.args)
		if err == nil || !strings.Contains(err.Error(), tt.what) || !strings.Contains(err.Error(), "cmd.exe") {
			t.Errorf("batchCommandLine(%q, %q) = %v, want an error saying %s", tt.bin, tt.args, err, tt.what)
		}
	}
}
