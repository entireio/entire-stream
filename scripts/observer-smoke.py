#!/usr/bin/env python3
"""External command + installed Claude hook -> ACP smoke test (no model calls).

Pass an unmodified Entire CLI, this repo's entire-stream binary and debug server.
All settings, git state, transcripts, cache and credentials are temporary.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile
import time
import urllib.request


def wait_text(path, pattern, process):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        match = re.search(pattern, path.read_text())
        if match:
            return match.group(1)
        if process.poll() is not None:
            raise RuntimeError(path.read_text())
        time.sleep(0.05)
    raise TimeoutError(path.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entire", required=True)
    parser.add_argument("--plugin", required=True)
    parser.add_argument("--debug-server", required=True)
    args = parser.parse_args()
    entire, plugin, debug = (str(Path(p).resolve()) for p in (args.entire, args.plugin, args.debug_server))
    with tempfile.TemporaryDirectory(prefix="entire-stream-smoke-") as tmp:
        root = Path(tmp).resolve()
        repo, home, bin_dir = (root / name for name in ("repo", "home", "bin"))
        for directory in (repo, home, bin_dir):
            directory.mkdir()
        for name, source in (("entire", entire), ("entire-stream", plugin)):
            target = bin_dir / (name + (".exe" if os.name == "nt" else ""))
            if os.name == "nt":
                shutil.copy2(source, target)
            else:
                target.symlink_to(source)
        env = os.environ.copy()
        for key in list(env):
            if key.startswith(("ENTIRE_", "GIT_", "CLAUDE", "PI_")):
                del env[key]
        env.update({
            "PATH": str(bin_dir) + os.pathsep + env["PATH"],
            "HOME": str(home), "USERPROFILE": str(home),
            "ENTIRE_CONFIG_DIR": str(root / "config"),
            "XDG_CACHE_HOME": str(root / "cache"), "XDG_DATA_HOME": str(root / "data"),
            "XDG_CONFIG_HOME": str(root / "xdg-config"),
            "ENTIRE_TOKEN_STORE": "file", "ENTIRE_TOKEN_STORE_PATH": str(root / "tokens.json"),
            "ENTIRE_TEST_AUTH_STORE_FILE": str(root / "auth.json"), "ENTIRE_TEST_TTY": "0",
            "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
        })

        def run(*command, input=None, check=True):
            return subprocess.run(command, input=input, stdin=subprocess.DEVNULL if input is None else None,
                                  text=True, cwd=repo, env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, timeout=20, check=check, start_new_session=True)

        run("git", "init", "-q")
        config_dir = repo / ".claude"
        config_dir.mkdir()
        shared = '{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo checkpoint-placeholder"}]}]}}'
        (config_dir / "settings.json").write_text(shared)
        local = config_dir / "settings.local.json"
        local.write_text('{"permissions":{"allow":["Bash(git status)"]}}')
        before = local.read_bytes()
        refusal = run("entire", "stream", check=False)
        assert refusal.returncode != 0 and local.read_bytes() == before, refusal
        run("entire", "stream", "hooks", "install")
        installed = local.read_bytes()
        run("entire", "stream", "hooks", "install")
        assert local.read_bytes() == installed, "install not idempotent"
        assert (config_dir / "settings.json").read_text() == shared
        run("git", "check-ignore", "--quiet", ".claude/settings.local.json")
        assert not (repo / ".gitignore").exists(), "modified shared gitignore"
        assert not (repo / ".entire" / "settings.json").exists(), "requires Entire checkpoint setup"
        settings = json.loads(installed)
        # Exercise the production Claude-home resolver, not a CLI testing override.
        claude_home = home / ".claude"
        store = claude_home / "projects" / re.sub(r"[^a-zA-Z0-9]", "-", str(repo))
        store.mkdir(parents=True)
        processes = []
        try:
            with (root / "server.log").open("w") as log:
                server = subprocess.Popen([debug, "--addr", "127.0.0.1:0", "--compact"],
                                          stdout=log, stderr=log, env=env, start_new_session=True)
            processes.append(server)
            endpoint = wait_text(root / "server.log", r"listening on (http://\S+/acp)", server)
            with (root / "observer.log").open("w") as log:
                observer = subprocess.Popen([str(bin_dir / "entire"), "stream", "--server", endpoint,
                                             "--claude-config-dir", str(claude_home)], cwd=repo,
                                            stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                            env=env, start_new_session=True)
            processes.append(observer)
            env["ENTIRE_STREAM"] = wait_text(root / "observer.log", r"ENTIRE_STREAM='([^']+)'", observer)
            session = "11111111-1111-4111-8111-111111111111"
            transcript = store / (session + ".jsonl")
            transcript.write_text("")

            def hook(event, **extra):
                payload = {"session_id": session, "transcript_path": str(transcript),
                           "cwd": str(repo), "hook_event_name": event, **extra}
                commands = [h["command"] for g in settings["hooks"][event] for h in g["hooks"]
                            if h.get("command") == "entire stream hook"]
                assert len(commands) == 1
                result = run(*shlex.split(commands[0]), input=json.dumps(payload))
                assert not result.stdout and not result.stderr, result

            hook("SessionStart", source="startup")
            hook("UserPromptSubmit", prompt="synthetic observer test")
            agent = "smoke-child"
            child_session = session + ":agent:" + agent
            child_transcript = store / session / "subagents" / ("agent-" + agent + ".jsonl")
            hook("SubagentStart", agent_id=agent, agent_type="Explore")
            records = [
                {"type": "user", "message": {"content": "synthetic observer test"}},
                {"type": "assistant", "message": {"content": [
                    {"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": "hello.txt"}}]}},
                {"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "t1", "content": "hello"}]}},
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Observed successfully."}]}},
            ]
            # Let hook-triggered retries expire. Native filesystem events must
            # deliver these tool records without any additional hook callbacks.
            time.sleep(1.5)
            with transcript.open("a") as out:
                for record in records[:-1]:
                    out.write(json.dumps(record) + "\n")
            base = endpoint.removesuffix("/acp")

            def wait_session(predicate, session_id=session):
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    with urllib.request.urlopen(base + "/debug/sessions", timeout=2) as response:
                        sessions = json.load(response)
                    for candidate in sessions:
                        if candidate["sessionId"] == session_id and predicate(candidate):
                            return candidate
                    time.sleep(0.1)
                raise AssertionError((root / "observer.log").read_text() + str(sessions))

            wait_session(lambda s: s.get("toolCalls", {}).get("t1", {}).get("status") == "completed")
            # Stop can precede the async transcript flush; the observer must wait.
            hook("Stop")
            with transcript.open("a") as out:
                out.write(json.dumps(records[-1]) + "\n")
            state = wait_session(lambda s: s["status"] == "idle" and s["updates"].get("agent_message_chunk") == 1)
            assert state["readOnly"] is True, state
            assert state["updates"]["user_message_chunk"] == 1, state
            assert state["updates"]["agent_message_chunk"] == 1, state
            hook("SessionEnd", reason="prompt_input_exit")
            wait_session(lambda s: s["status"] == "closed")
            # A background child stays observable after its parent stops/closes.
            # Create its nested directory after all bounded retries have expired.
            wait_session(lambda s: s.get("parent") == session and s.get("readOnly") is True, child_session)
            time.sleep(1.5)
            child_transcript.parent.mkdir(parents=True)
            child_record = {"type": "assistant", "message": {"content": "Background child output"}}
            child_transcript.write_text(json.dumps(child_record) + "\n")
            wait_session(lambda s: s["updates"].get("agent_message_chunk") == 1, child_session)
            # The stop hook may precede a partial asynchronous transcript flush.
            with child_transcript.open("a") as out:
                out.write(json.dumps(child_record))
            hook("SubagentStop", agent_id=agent, agent_type="Explore",
                 agent_transcript_path=str(child_transcript), last_assistant_message="NOT FORWARDED FROM HOOK")
            time.sleep(1.2)
            wait_session(lambda s: s["status"] != "ended" and s["updates"].get("agent_message_chunk") == 1, child_session)
            with child_transcript.open("a") as out:
                out.write("\n")
            wait_session(lambda s: s["status"] == "ended" and s["updates"].get("agent_message_chunk") == 2, child_session)
            wait_session(lambda s: s["status"] == "closed" and len(s["subagents"]) == 1
                         and s["subagents"][0]["state"] == "completed")
            run("entire", "stream", "hooks", "uninstall")
            remaining = json.loads(local.read_text())
            assert "hooks" not in remaining and remaining["permissions"]["allow"] == ["Bash(git status)"]
            assert (config_dir / "settings.json").read_text() == shared
            print("PASS: external plugin -> native hooks -> read-only parent and background subagent ACP; idle wakeup, partial flush, and local install/uninstall verified")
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
