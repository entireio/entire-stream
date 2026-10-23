//go:build !unix

package main

import (
	"context"
	"errors"
	"io"
)

// runOutageProxy needs SIGUSR1 and SIGUSR2, which this system lacks.
func runOutageProxy(context.Context, string, string, io.Writer) error {
	return errors.New("--outage-proxy is only available on Unix systems")
}
