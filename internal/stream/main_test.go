package stream

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
)

// rootMainEnv makes the test binary, run as `<binary> stream args...`, run
// `entire stream args...` (Run) and exit with its result: what a fake agent
// window runs (refuse_unix_test.go).
const rootMainEnv = "ENTIRE_TEST_STREAM_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(rootMainEnv) == "1" && len(os.Args) > 1 && os.Args[1] == "stream" {
		err := Run(context.Background(), os.Args[2:], os.Stdin, os.Stdout, os.Stderr)
		var exit *ExitCodeError
		switch {
		case errors.As(err, &exit):
			os.Exit(exit.Code)
		case err != nil:
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}
