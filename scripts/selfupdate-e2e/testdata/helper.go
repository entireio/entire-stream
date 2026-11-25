// Command helper is test support for run.sh and run.ps1, built by them; it
// sits under testdata so it is not part of the module's packages.
//
// Built as "serve", it is the mock release host: it serves a directory on
// 127.0.0.1 (the CLI accepts plain HTTP only on loopback) and writes the
// port it got to a file. Built as "claude", it is a fake Claude Code that
// sleeps ENTIRE_TEST_FAKE_CLAUDE_SECONDS (default 15; the entire CLI passes
// only ENTIRE_ and a few other variables to a plugin, hence the name), so `entire stream claude` keeps
// entire-stream running while its background upgrade replaces it.
package main

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func main() {
	name := strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe")
	if name == "claude" {
		secs, err := strconv.Atoi(os.Getenv("ENTIRE_TEST_FAKE_CLAUDE_SECONDS"))
		if err != nil {
			secs = 15
		}
		fmt.Println("fake claude, sleeping", secs, "s:", strings.Join(os.Args[1:], " "))
		time.Sleep(time.Duration(secs) * time.Second)
		return
	}
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: serve DIR PORTFILE")
		os.Exit(2)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	if err := os.WriteFile(os.Args[2], []byte(port), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	srv := &http.Server{Handler: http.FileServer(http.Dir(os.Args[1])), ReadHeaderTimeout: 10 * time.Second}
	if err := srv.Serve(ln); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
