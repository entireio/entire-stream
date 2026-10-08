#!/usr/bin/env python3
"""Synthetic CLI-hook -> observer -> ACP viewer smoke test. No Claude/API calls.

Pass freshly built --entire and --debug-server binaries. All CLI/git state,
transcripts, config, cache and credentials are isolated in a temporary directory.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.request


def wait_text(path, pattern, process):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        text = path.read_text()
        match = re.search(pattern, text)
        if match:
            return match.group(1)
        if process.poll() is not None:
            raise RuntimeError(text)
        time.sleep(0.05)
    raise TimeoutError(path.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entire", required=True)
    parser.add_argument("--debug-server", required=True)
    args = parser.parse_args()
    entire, debug = str(Path(args.entire).resolve()), str(Path(args.debug_server).resolve())
    with tempfile.TemporaryDirectory(prefix="entire-observer-smoke-") as tmp:
        root = Path(tmp)
        repo = root / "repo"
        repo.mkdir()
        home = root / "home"
        home.mkdir()
        store = root / "transcripts"
        store.mkdir()
        env = os.environ.copy()
        for key in list(env):
            if key.startswith(("ENTIRE_", "GIT_", "CLAUDE", "PI_")):
                del env[key]
        env.update({
            "HOME": str(home), "ENTIRE_CONFIG_DIR": str(root / "config"),
            "XDG_CACHE_HOME": str(root / "cache"), "ENTIRE_TOKEN_STORE": "file",
            "ENTIRE_TOKEN_STORE_PATH": str(root / "tokens.json"),
            "ENTIRE_TEST_AUTH_STORE_FILE": str(root / "auth.json"),
            "ENTIRE_TEST_CLAUDE_PROJECT_DIR": str(store), "ENTIRE_TEST_TTY": "0",
            "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_TERMINAL_PROMPT": "0",
        })

        def run(*command, input=None):
            return subprocess.run(command, input=input, text=True, cwd=repo, env=env,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  timeout=20, check=True, start_new_session=True)

        run("git", "init", "-q")
        run("git", "config", "user.name", "Observer Test")
        run("git", "config", "user.email", "observer@example.test")
        run("git", "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "init")
        (repo / ".entire").mkdir()
        (repo / ".entire" / "settings.json").write_text(json.dumps({"enabled": True, "telemetry": False}))
        processes = []
        try:
            with (root / "server.log").open("w") as log:
                server = subprocess.Popen([debug, "--addr", "127.0.0.1:0", "--compact"],
                                          stdout=log, stderr=log, env=env, start_new_session=True)
            processes.append(server)
            endpoint = wait_text(root / "server.log", r"listening on (http://\S+/acp)", server)
            with (root / "observer.log").open("w") as log:
                observer = subprocess.Popen([entire, "stream", "--server", endpoint], cwd=repo,
                                            stdout=log, stderr=log, env=env, start_new_session=True)
            processes.append(observer)
            env["ENTIRE_STREAM"] = wait_text(root / "observer.log", r"ENTIRE_STREAM='([^']+)'", observer)
            session = "11111111-1111-4111-8111-111111111111"
            transcript = store / (session + ".jsonl")
            transcript.write_text("")

            def hook(verb, event, **extra):
                payload = {"session_id": session, "transcript_path": str(transcript),
                           "cwd": str(repo), "hook_event_name": event, **extra}
                run(entire, "hooks", "claude-code", verb, input=json.dumps(payload))

            hook("session-start", "SessionStart", source="startup")
            hook("user-prompt-submit", "UserPromptSubmit", prompt="synthetic observer test")
            records = [
                {"type": "user", "message": {"content": "synthetic observer test"}},
                {"type": "assistant", "message": {"content": [
                    {"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": "hello.txt"}}]}},
                {"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "t1", "content": "hello"}]}},
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Observed successfully."}]}},
            ]
            with transcript.open("a") as out:
                for record in records:
                    out.write(json.dumps(record) + "\n")
            # Let the observer read while the agent would still be active.
            base = endpoint.removesuffix("/acp")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                with urllib.request.urlopen(base + "/debug/sessions", timeout=2) as response:
                    sessions = json.load(response)
                if sessions and sessions[0].get("toolCalls", {}).get("t1", {}).get("status") == "completed":
                    break
                time.sleep(0.1)
            else:
                raise AssertionError((root / "observer.log").read_text())
            assert sessions[0]["readOnly"] is True, sessions
            assert sessions[0]["updates"]["user_message_chunk"] == 1, sessions
            assert sessions[0]["updates"]["agent_message_chunk"] == 1, sessions
            # Real SessionEnd hook exercises closure without needing a model response.
            hook("session-end", "SessionEnd", reason="prompt_input_exit")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                with urllib.request.urlopen(base + "/debug/sessions", timeout=2) as response:
                    sessions = json.load(response)
                if sessions[0]["status"] == "closed":
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("SessionEnd was not observed")
            print("PASS: real Entire hooks -> transcript tail -> ACP; read-only session, text and tool result visible")
        finally:
            for process in reversed(processes):
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    main()
