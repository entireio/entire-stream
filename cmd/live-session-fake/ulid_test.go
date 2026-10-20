package main

import (
	"bytes"
	"regexp"
	"testing"
	"time"
)

// entire-api's stream_id pattern.
var ulidPattern = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`)

func TestNewULID(t *testing.T) {
	zeros := func() *bytes.Reader { return bytes.NewReader(make([]byte, 10)) }

	// The ULID spec's example timestamp encodes as 01ARYZ6S41.
	got, err := newULID(time.UnixMilli(1469918176385), zeros())
	if err != nil {
		t.Fatal(err)
	}
	if want := "01ARYZ6S41" + "0000000000000000"; got != want {
		t.Fatalf("newULID = %s, want %s", got, want)
	}

	random, err := newULID(time.Now(), bytes.NewReader(bytes.Repeat([]byte{0xff}, 10)))
	if err != nil {
		t.Fatal(err)
	}
	if !ulidPattern.MatchString(random) {
		t.Fatalf("%s does not match entire-api's stream_id pattern", random)
	}

	later, err := newULID(time.UnixMilli(1469918176386), zeros())
	if err != nil {
		t.Fatal(err)
	}
	if later <= got {
		t.Fatalf("a later ULID %s does not sort after %s", later, got)
	}
}
