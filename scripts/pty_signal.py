"""Drive a command in a pseudo-terminal and check it exits on SIGTERM.

usage: pty_signal.py WAIT_TEXT [KEYS AFTER_TEXT] -- COMMAND...

Waits until the output contains WAIT_TEXT; optionally types KEYS and waits
for AFTER_TEXT; then sends SIGTERM. Passes when the process exits within 3 s
and has left the alternate screen (restored the terminal). Used by
cmd/entire-stream's status-screen regression test.
"""
import os
import pty
import select
import signal
import subprocess
import sys
import time

sep = sys.argv.index("--")
spec, cmd = sys.argv[1:sep], sys.argv[sep + 1:]
master, slave = pty.openpty()
proc = subprocess.Popen(cmd, stdin=slave, stdout=slave, stderr=slave)
# The slave stays open here until the end: macOS drops unread output once
# the last slave descriptor closes, which would hide the final restore.
out = b""


def wait_for(text, seconds=10):
    global out
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        r, _, _ = select.select([master], [], [], 0.1)
        if r:
            try:
                out += os.read(master, 65536)
            except OSError:
                break
        if text.encode() in out:
            return
    raise SystemExit(f"FAIL: never saw {text!r}; output tail: {out[-400:]!r}")


try:
    wait_for(spec[0])
    if len(spec) == 3:
        os.write(master, spec[1].encode())
        wait_for(spec[2])
    proc.send_signal(signal.SIGTERM)
    # Keep draining like a real terminal: a full pty buffer would block the
    # program's own writes and look like a hang.
    deadline = time.monotonic() + 3
    while proc.poll() is None and time.monotonic() < deadline:
        r, _, _ = select.select([master], [], [], 0.05)
        if r:
            out += os.read(master, 65536)
    if proc.poll() is None:
        raise SystemExit("FAIL: still running 3 s after SIGTERM")
    while True:
        r, _, _ = select.select([master], [], [], 0.2)
        if not r:
            break
        try:
            out += os.read(master, 65536)
        except OSError:
            break
    if b"\x1b[?1049l" not in out:
        raise SystemExit("FAIL: exited without restoring the terminal")
    print("PASS")
finally:
    if proc.poll() is None:
        proc.kill()
        proc.wait()
    os.close(slave)
    os.close(master)
