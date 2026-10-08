"""Run from repo root after building /tmp/entire-stream-review-v1.

Uses a disposable run directory and PTY; never attaches a real agent.
Exits nonzero when SIGTERM fails to close an already-finished status screen.
"""
import os
import pty
import select
import signal
import subprocess
import tempfile
import time

with tempfile.TemporaryDirectory(prefix="es-review-") as directory:
    master, slave = pty.openpty()
    process = subprocess.Popen(
        ["/tmp/entire-stream-review-v1", "claude:no-such-review-session",
         "--server", "http://127.0.0.1:1/acp"],
        stdin=slave, stdout=slave, stderr=slave,
        env=dict(os.environ, ENTIRE_STREAM_RUN_DIR=directory),
    )
    os.close(slave)
    failed = False
    try:
        output = b""
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            readable, _, _ = select.select([master], [], [], 0.1)
            if readable:
                output += os.read(master, 65536)
            if b"ERROR / INCOMPLETE" in output:
                break
        if b"ERROR / INCOMPLETE" not in output:
            raise RuntimeError("did not reach the expected finished error screen")
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=1)
            print("PASS: SIGTERM exits the finished status screen")
        except subprocess.TimeoutExpired:
            failed = True
            print("FAIL: SIGTERM does not exit the finished status screen")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(master)
    raise SystemExit(1 if failed else 0)
