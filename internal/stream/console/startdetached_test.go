package console

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
)

// A start that fails in a way the next attempt may avoid is retried with a
// fresh command (a started-and-failed exec.Cmd answers "already started"
// forever), under the next attributes; one that works, or fails otherwise,
// ends the tries.
func TestStartWithFallback(t *testing.T) {
	t.Parallel()
	first, second := &syscall.SysProcAttr{}, &syscall.SysProcAttr{}
	var made []*exec.Cmd
	newCmd := func(bin string) func() *exec.Cmd {
		return func() *exec.Cmd {
			c := exec.Command(bin, "-test.run=^$") //nolint:noctx // ourselves or nothing
			made = append(made, c)
			return c
		}
	}
	// Which error asks for a retry is not the test's: the lookup of a missing
	// program fails differently per system.
	notFound := func(error) bool { return true }

	// The first try fails (no such program), the retry's command works.
	bins := []string{"/no/such/program", os.Args[0]}
	next := 0
	cmd, err := startWithFallback(func() *exec.Cmd {
		c := newCmd(bins[next])()
		next++
		return c
	}, []*syscall.SysProcAttr{first, second}, notFound)
	if err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait() //nolint:errcheck // the child runs no test
	if len(made) != 2 || made[0] == made[1] || cmd != made[1] {
		t.Fatalf("%d commands made, started %p; want a fresh second one", len(made), cmd)
	}
	if made[0].SysProcAttr != first || made[1].SysProcAttr != second {
		t.Fatal("the attempts did not run under their attributes in turn")
	}

	// An error the retry can't help is returned at once.
	made = nil
	if _, err := startWithFallback(newCmd("/no/such/program"), []*syscall.SysProcAttr{first, second},
		func(error) bool { return false }); err == nil || len(made) != 1 {
		t.Fatalf("a final error: %v after %d tries, want an error after 1", err, len(made))
	}
	// And the last attempt's error stands.
	made = nil
	if _, err := startWithFallback(newCmd("/no/such/program"), []*syscall.SysProcAttr{first, second}, notFound); err == nil || len(made) != 2 {
		t.Fatalf("the last error: %v after %d tries, want an error after 2", err, len(made))
	}
}
