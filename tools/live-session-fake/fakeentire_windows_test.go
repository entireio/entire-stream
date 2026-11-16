package main

import "testing"

// fakeEntire skips the test: the fake entire is a shell script.
func fakeEntire(t *testing.T) string {
	t.Helper()
	t.Skip("fake entire is a shell script")
	return ""
}
