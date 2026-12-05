package pi

import (
	"context"
	"fmt"
	"os"
	"testing"
)

// mainEnv makes the test binary, run as `<binary> pi args...`, run
// `entire stream pi args...` (Run) and exit with its result: what the fake
// pi window runs, and the background run StreamOwn starts.
const mainEnv = "ENTIRE_TEST_PI_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(mainEnv) == "1" && len(os.Args) > 1 && os.Args[1] == piBinName {
		if err := Run(context.Background(), os.Args[2:], os.Stdin, os.Stdout, os.Stderr); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}
