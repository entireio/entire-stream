//go:build unix

package localfs

import "syscall"

// Nonblocking opens avoid hanging if a regular file is raced with a FIFO.
const readFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW

// appendFlags: never through a link, and never hanging on a FIFO.
const appendFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW
