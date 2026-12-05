package console

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// jobLimits are the agent's job object's limits: the agent and what it
// started are killed when the job's last handle closes, with the host
// (JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE).
const jobLimits = 0x2000

// StartAgent starts the agent in a new process group (which has Ctrl-C
// turned off: no console event reaches it), and in a job object that kills it,
// and what it started, when the job's last handle closes: when the agent
// exits, or with this host when it dies (no watcher here). What the agent
// starts before it joins the job, just after it starts, is not tracked.
func StartAgent(cmd *exec.Cmd) (<-chan error, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
	job, err := killOnCloseJob()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = windows.CloseHandle(job) //nolint:errcheck // nothing in it
		return nil, err              //nolint:wrapcheck // the driver says what failed to start
	}
	if err := joinJob(job, cmd.Process.Pid); err != nil {
		_ = cmd.Process.Kill()       //nolint:errcheck // not in the job: stop it here
		_ = cmd.Wait()               //nolint:errcheck // and reap it
		_ = windows.CloseHandle(job) //nolint:errcheck // nothing in it
		return nil, err
	}
	exited := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		_ = windows.CloseHandle(job) //nolint:errcheck // closing kills what the agent left
		exited <- err
	}()
	return exited, nil
}

// killOnCloseJob is a new job object whose processes are killed when its
// last handle closes (jobLimits).
func killOnCloseJob() (windows.Handle, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, fmt.Errorf("create job object: %w", err)
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{LimitFlags: jobLimits},
	}
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil { //nolint:gosec // the job API's own struct
		return 0, errors.Join(fmt.Errorf("set job object limits: %w", err), windows.CloseHandle(job))
	}
	return job, nil
}

// joinJob puts process pid in job.
func joinJob(job windows.Handle, pid int) error {
	p, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid)) //nolint:gosec // a pid fits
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

// StopAgent kills the agent; the job kills what it started.
func StopAgent(p *os.Process) error { return p.Kill() } //nolint:wrapcheck // the driver says what failed

// KillAgent kills the agent.
func KillAgent(p *os.Process) error { return p.Kill() } //nolint:wrapcheck // as above
