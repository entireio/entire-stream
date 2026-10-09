//go:build unix

package localfs

import "syscall"

// Nonblocking opens avoid hanging if a regular file is raced with a FIFO.
const readFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW
