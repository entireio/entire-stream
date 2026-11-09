//go:build unix

package localfs

import "syscall"

// Nonblocking opens avoid hanging if a regular file is raced with a FIFO.
const readFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW

// appendFlags make opening a symbolic link fail instead of following it,
// and opening a FIFO fail (no reader) instead of hanging until one appears;
// writes to a regular file are unaffected.
const appendFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW
