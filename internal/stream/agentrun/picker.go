package agentrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/term"
)

// Pick is entire stream with no arguments: with console sessions running
// on this machine, it lists them and, on a terminal, attaches to the one
// chosen. listed is false when none runs: the caller shows its help.
func Pick(ctx context.Context, in io.Reader, out io.Writer) (listed bool, err error) {
	hosts, err := Hosts()
	if err != nil || len(hosts) == 0 {
		return false, nil //nolint:nilerr // an unusable per-user folder lists nothing: the help shows
	}
	f, isFile := in.(*os.File)
	interactive := isFile && term.IsTerminal(int(f.Fd()))
	return pick(ctx, hosts, time.Now(), in, out, interactive, func(ctx context.Context, e HostEntry) error {
		err := AttachHost(ctx, e, in, out)
		if errors.Is(err, ErrDetached) {
			return nil
		}
		return err
	})
}

func pick(ctx context.Context, hosts []HostEntry, now time.Time, in io.Reader, out io.Writer, interactive bool,
	attach func(context.Context, HostEntry) error,
) (bool, error) {
	refW, dirW := 0, 0
	for _, e := range hosts {
		refW, dirW = max(refW, len(e.Ref())), max(dirW, len(e.Checkout))
	}
	var b strings.Builder
	b.WriteString("Running console sessions on this machine:\n")
	for i, e := range hosts {
		fmt.Fprintf(&b, "  %d) %-*s  %-*s  started %s  %s\n", i+1, refW, e.Ref(), dirW, e.Checkout, ago(now.Sub(e.Started)), terminals(e.Terminals))
	}
	if !interactive {
		fmt.Fprintf(&b, "Reattach: entire stream %s:<session-id>\n", hosts[0].Program)
		_, err := io.WriteString(out, b.String())
		return true, err //nolint:wrapcheck // the terminal's
	}
	fmt.Fprintf(&b, "Attach which? [1-%d] ", len(hosts))
	if _, err := io.WriteString(out, b.String()); err != nil {
		return true, err //nolint:wrapcheck // as above
	}
	line := readLine(in)
	n, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || n < 1 || n > len(hosts) {
		return true, nil //nolint:nilerr // empty or not a number: quit
	}
	return true, attach(ctx, hosts[n-1])
}

// readLine reads one line from in, a byte at a time: what follows stays
// for the attached terminal (a buffered read would take it).
func readLine(in io.Reader) string {
	var b strings.Builder
	var c [1]byte
	for {
		n, err := in.Read(c[:])
		if n == 1 {
			if c[0] == '\n' {
				return b.String()
			}
			b.WriteByte(c[0])
		}
		if err != nil {
			return b.String()
		}
	}
}

func terminals(n int) string {
	switch n {
	case 0:
		return "detached"
	case 1:
		return "1 terminal"
	}
	return fmt.Sprintf("%d terminals", n)
}
