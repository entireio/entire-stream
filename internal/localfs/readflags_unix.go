//go:build unix

package localfs

import "syscall"

// Nonblocking opens avoid hanging if a regular file is raced with a FIFO.
const readFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW

// appendFlags make opening a symbolic link fail instead of following it.
const appendFlags = syscall.O_NOFOLLOW
