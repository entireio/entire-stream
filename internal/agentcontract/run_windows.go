//go:build windows

package agentcontract

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Run runs an agent once in c.Cwd and waits for it to exit. The agent's
// exit status is ignored: an agent run with no login or a dummy key fails
// after writing the session, one with a real key (Cursor, Droid)
// succeeds. Its output is logged.
//
// The agent runs in a job object, which the run timeout terminates whole,
// and which is closed, killing what is left in it, once the agent exits: a
// helper it started (node under an npm .cmd shim, an MCP server) neither
// outlives the test nor, holding the output pipe, keeps Run waiting. What
// the agent starts before it joins the job, just after it starts, is not
// tracked.
func Run(t *testing.T, c Checkout, env []string, command string, args ...string) {
	t.Helper()
	job, err := killOnCloseJob()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := windows.CloseHandle(job); err != nil {
			t.Errorf("close %s's job: %v", command, err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), runTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command, args...)
	cmd.Dir, cmd.Env = c.Cwd, withPWD(env, c.Cwd)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.Cancel = func() error { return windows.TerminateJobObject(job, 1) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", command, err)
	}
	if err := join(job, cmd.Process.Pid); err != nil {
		killErr := cmd.Process.Kill()
		t.Fatalf("%s: %v (kill: %v, wait: %v)", command, err, killErr, cmd.Wait())
	}
	err = cmd.Wait()
	t.Logf("%s %s (in %s): %v\n%s", command, strings.Join(args, " "), c.Cwd, err, tail(out.Bytes()))
	if ctx.Err() != nil {
		t.Fatalf("%s did not exit within %v", command, runTimeout)
	}
}

// killOnCloseJob is a new job object whose processes are killed when its
// last handle closes.
func killOnCloseJob() (windows.Handle, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, fmt.Errorf("create job object: %w", err)
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE},
	}
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		return 0, errors.Join(fmt.Errorf("set job object limits: %w", err), windows.CloseHandle(job))
	}
	return job, nil
}

// join puts process pid in job: the processes it starts from then on are
// in the job too.
func join(job windows.Handle, pid int) error {
	p, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return fmt.Errorf("open process %d: %w", pid, err)
	}
	if err := windows.AssignProcessToJobObject(job, p); err != nil {
		return errors.Join(fmt.Errorf("put process %d in the job: %w", pid, err), windows.CloseHandle(p))
	}
	if err := windows.CloseHandle(p); err != nil {
		return fmt.Errorf("close process %d: %w", pid, err)
	}
	return nil
}
