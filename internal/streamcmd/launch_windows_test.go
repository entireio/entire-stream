package streamcmd

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
// like cursor-agent.cmd, gets each argument unchanged: cmd.exe neither
// splits nor runs any part of it.
func TestBatchAgentGetsItsArguments(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "args.json")
	injected := filepath.Join(dir, "injected")
	for _, launcher := range []struct{ name, setup string }{
		{"pi.cmd", ""},
		{"cursor-agent.cmd", "setlocal enabledelayedexpansion\r\n"},
	} {
		bat := filepath.Join(dir, launcher.name)
		body := "@echo off\r\n" + launcher.setup + `"` + exe + `" -test.run=TestDumpArgsHelper -- %*` + "\r\n"
		if err := os.WriteFile(bat, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(dumpArgsEnv, out)
		args := []string{"review the & echo x > " + injected, "a|b", "<in> (x) ^caret", `C:\dir\`, "", "two  spaces\ttab", "ünïcode"}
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
