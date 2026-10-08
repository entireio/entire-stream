"""Interop check: drive acp-debug-server with the official ACP Python SDK.

usage: python client.py [URL]   (default http://127.0.0.1:8787/acp)

Requires the packages in requirements.txt (Python 3.12+); `mise run test:interop`
installs them into .venv and runs this against a fresh server.

1. As @peyton: initialize, session/new, session/prompt, then POST agent-side
   session/update notifications (what entire stream will send).
2. As @alice on a NEW connection: check advertised capabilities, list
   sessions, load the session (history must be replayed through the SDK's
   session_update callback), receive updates the owner sends AFTER the load
   (live forwarding), resume it, send its own prompt (the owner must receive
   it; the resumer must not get it echoed), then close it.
Exits non-zero on any mismatch.
"""
import asyncio
import base64
import json
import sys
import time

import httpx
from acp import connect_to_agent, text_block
from acp.http import create_http_stream

UPDATES = ["first", "second", "third"]
LIVE = ["live-1", "live-2"]


def jwt(handle: str) -> str:
    enc = lambda o: base64.urlsafe_b64encode(json.dumps(o).encode()).rstrip(b"=").decode()
    claims = {"iss": "https://entire.io", "sub": f"id-{handle}", "handle": handle, "exp": int(time.time()) + 3600}
    return f"{enc({'alg': 'RS256'})}.{enc(claims)}.sig"


class Recorder:
    def __init__(self) -> None:
        self.updates: list[tuple[str, object]] = []

    async def session_update(self, session_id, update, **kw):
        self.updates.append((session_id, update))

    async def request_permission(self, *a, **kw):
        raise NotImplementedError


def texts_of(recorder: Recorder, session_id: str) -> list[str]:
    out = []
    for sid, u in recorder.updates:
        text = getattr(getattr(u, "content", None), "text", None)
        if sid == session_id and text is not None:
            out.append(text)
    return out


def check(cond: bool, what: str) -> None:
    if not cond:
        sys.exit(f"interop: FAIL: {what}")
    print(f"interop: ok: {what}")


async def connect(url: str, handle: str, recorder: Recorder):
    headers = {"Authorization": f"Bearer {jwt(handle)}"}
    transport = create_http_stream(url, headers=headers)
    conn = connect_to_agent(recorder, transport)
    return conn, transport


async def main(url: str) -> None:
    # 1. owner session + agent-side updates
    owner = Recorder()
    conn, transport = await connect(url, "peyton", owner)
    await asyncio.wait_for(conn.initialize(protocol_version=1), 10)
    sess = await asyncio.wait_for(conn.new_session(cwd="/repo", mcp_servers=[]), 10)
    resp = await asyncio.wait_for(conn.prompt(session_id=sess.session_id, prompt=[text_block("hi")]), 10)
    check(resp.stop_reason == "end_turn", "prompt ends with end_turn")

    connection_id = transport._connection_id  # the SDK doesn't expose it publicly
    if not isinstance(connection_id, str) or not connection_id:
        sys.exit("interop: FAIL: no connection id on transport._connection_id; "
                 "this script is pinned to agent-client-protocol==0.12.1 (private SDK state)")

    async def agent_send(texts: list[str]) -> None:
        async with httpx.AsyncClient() as raw:
            for text in texts:
                r = await raw.post(url, headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {jwt('peyton')}",
                    "Acp-Connection-Id": connection_id,
                    "Acp-Session-Id": sess.session_id,
                }, json={"jsonrpc": "2.0", "method": "session/update", "params": {
                    "sessionId": sess.session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}},
                }})
                check(r.status_code == 202, f"agent-side update {text!r} accepted")

    await agent_send(UPDATES)

    # 2. a different user reconnects on a new connection
    viewer = Recorder()
    conn2, transport2 = await connect(url, "alice", viewer)
    init = await asyncio.wait_for(conn2.initialize(protocol_version=1), 10)
    caps = init.agent_capabilities
    check(caps.load_session is True, "agent advertises loadSession")
    check(caps.session_capabilities.resume is not None and caps.session_capabilities.close is not None
          and caps.session_capabilities.list is not None, "agent advertises resume/close/list")

    listed = await asyncio.wait_for(conn2.list_sessions(cwd="/repo"), 10)
    check(any(s.session_id == sess.session_id for s in listed.sessions), "session/list includes the session")

    await asyncio.wait_for(conn2.load_session(cwd="/repo", session_id=sess.session_id, mcp_servers=[]), 10)
    await asyncio.sleep(0.2)
    texts = texts_of(viewer, sess.session_id)
    history = ["hi"] + UPDATES  # the owner's prompt is part of the history, as ACP's load requires
    check(texts == history, f"session/load replayed history (incl. the owner's prompt) through the SDK callback: {texts}")

    await agent_send(LIVE)
    for _ in range(50):
        texts = texts_of(viewer, sess.session_id)
        if texts == history + LIVE:
            break
        await asyncio.sleep(0.05)
    check(texts == history + LIVE, f"updates sent after the load arrived live, once each: {texts[len(history):]}")

    await asyncio.wait_for(conn2.resume_session(session_id=sess.session_id, cwd="/repo"), 10)
    print("interop: session/resume returned")

    # the resumer adds its own message; the owner sees it, the resumer gets no echo
    before = len(viewer.updates)
    r = await asyncio.wait_for(conn2.prompt(session_id=sess.session_id, prompt=[text_block("alice asks")]), 10)
    check(r.stop_reason == "end_turn", "resumer's prompt answered")
    for _ in range(50):
        relayed = [u for sid, u in owner.updates if getattr(u, "session_update", "") == "user_message_chunk"]
        if relayed:
            break
        await asyncio.sleep(0.05)
    check(len(relayed) == 1 and relayed[0].content.text == "alice asks", "owner received the resumer's prompt as user_message_chunk")
    await asyncio.sleep(0.2)
    check(len(viewer.updates) == before, "resumer got no echo of its own prompt")
    await asyncio.wait_for(conn2.close_session(session_id=sess.session_id), 10)
    print("interop: session/close returned")

    for c, t in ((conn, transport), (conn2, transport2)):
        await c.close()
        await t.close()
    print("interop: PASS")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8787/acp"))
