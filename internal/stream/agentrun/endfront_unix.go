//go:build unix

package agentrun

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"
)

// endSignalWait is how long the front waits, at a SIGTERM or SIGHUP with
// stdin still open, for stdin's end: a host going (Claude Code closes a held
// child's stdin, then signals its tree) rather than `/entire stream off`.
const endSignalWait = 250 * time.Millisecond

// EndOnEOFFront runs `attach --end-on-stdin-eof` as a front for a worker,
// this same command (os.Args, unchanged), so that a plugin host ending its
// child's process tree as it exits leaves the close to finish. Claude Code
// closes a held child's stdin, then SIGTERMs every process descended from
// it and SIGKILLs them about 0.6 s later, sooner than the settle and the
// close. So the front starts a launcher, which starts the worker in a
// session of its own and exits: the worker, no longer a descendant of the
// host, closes the session at stdin's end (passed through, as are stdout
// and stderr). The front passes a Ctrl-C on, and a SIGTERM or SIGHUP unless
// stdin ends within endSignalWait (the host going, not `/entire stream
// off`), and returns the worker's exit (its code as an *ExitCodeError: the
// worker printed its errors). The worker reports its pid and exit code on
// fd 4 and reads the front's death on fd 3 (endWorkerWatch). handled is
// false, and nothing runs, in the worker, or when stdin is no file to pass
// on (a test's pipe).
func EndOnEOFFront(in io.Reader, out, errout io.Writer) (handled bool, err error) {
	switch {
	case os.Getenv(endLaunchEnv) == "1":
		return true, launchEndWorker()
	case IsEndWorker():
		endWorkerStart()
		return false, nil
	}
	stdin, ok := in.(*os.File)
	if !ok || IsDetached() {
		return false, nil
	}
	return true, runEndFront(stdin, out, errout)
}

// endWorkerStart keeps the worker's pipes and marker to itself (the
// processes it starts, such as the entire CLI, inherit none: a child holding
// the report open would hide the worker's exit from the front) and reports
// its pid to the front.
func endWorkerStart() {
	syscall.CloseOnExec(endFrontFD)
	syscall.CloseOnExec(endReportFD)
	_ = os.Unsetenv(endWorkerEnv) // IsEndWorker read it already
	fmt.Fprintf(endReport(), "pid %d\n", os.Getpid())
}

// launchEndWorker starts the worker, in a session of its own with the
// launcher's stdio and fds 3 and 4, and returns at once: the launcher's
// exit leaves the worker to init, out of the host's tree.
func launchEndWorker() error {
	cmd := exec.Command(os.Args[0], os.Args[1:]...) //nolint:gosec,noctx // this very command, as the worker; it outlives the launcher
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{endFront(), endReport()}
	cmd.Env = append(slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, endLaunchEnv+"=") }), endWorkerEnv+"=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start the attach worker: %w", err)
	}
	return cmd.Process.Release() //nolint:wrapcheck // nothing to release on Unix
}

func runEndFront(stdin *os.File, out, errout io.Writer) error {
	frontR, frontW, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create the worker's pipe: %w", err)
	}
	defer frontW.Close() // held for the front's life: its EOF is the front gone
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_ = frontR.Close()
		return fmt.Errorf("create the worker's pipe: %w", err)
	}
	defer reportR.Close()
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	ignoreBrokenPipe()

	launcher := exec.Command(os.Args[0], os.Args[1:]...) //nolint:gosec,noctx // this very command, as the launcher
	launcher.Stdin, launcher.Stdout, launcher.Stderr = stdin, out, errout
	launcher.ExtraFiles = []*os.File{frontR, reportW}
	launcher.Env = append(os.Environ(), endLaunchEnv+"=1")
	err = launcher.Run()
	_ = frontR.Close()
	_ = reportW.Close()
	if err != nil {
		return fmt.Errorf("the attach launcher: %w", err)
	}

	ended := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, stdin) //nolint:errcheck // an error ends it as EOF does
		close(ended)
	}()
	pids, exits := make(chan int, 1), make(chan int, 1)
	go func() {
		code := -1
		sc := bufio.NewScanner(reportR)
		for sc.Scan() {
			var n int
			if _, err := fmt.Sscanf(sc.Text(), "pid %d", &n); err == nil {
				pids <- n
			} else if _, err := fmt.Sscanf(sc.Text(), "exit %d", &n); err == nil {
				code = n
			}
		}
		exits <- code // the report's EOF: the worker gone
	}()
	return endFrontLoop(signals, ended, pids, exits, func(pid int, sig syscall.Signal) {
		_ = syscall.Kill(pid, sig) //nolint:errcheck // gone already: its report ends
	})
}

// endFrontLoop is the front's wait for its worker: it returns the exit the
// worker reports (exits, -1 for none), and passes the signals on to the
// worker (pids) with kill: a Ctrl-C at once, a SIGTERM or SIGHUP unless
// stdin ends (ended) within endSignalWait, the host going. A signal before
// the worker's pid is held until the pid comes.
func endFrontLoop(signals <-chan os.Signal, ended <-chan struct{}, pids <-chan int, exits <-chan int, kill func(pid int, sig syscall.Signal)) error {
	worker := 0
	var held []syscall.Signal
	for {
		select {
		case worker = <-pids:
			for _, sig := range held {
				kill(worker, sig)
			}
			held = nil
		case code := <-exits:
			switch code {
			case 0:
				return nil
			case -1:
				return errors.New("the attach worker ended without saying how")
			default:
				return &ExitCodeError{Code: code, Agent: "entire stream attach"}
			}
		case sig := <-signals:
			if sig != os.Interrupt {
				select {
				case <-ended:
					continue // the host is going: the worker closes the session
				case <-time.After(endSignalWait):
				}
			}
			s, ok := sig.(syscall.Signal)
			switch {
			case !ok:
			case worker > 0:
				kill(worker, s)
			default:
				held = append(held, s)
			}
		}
	}
}
