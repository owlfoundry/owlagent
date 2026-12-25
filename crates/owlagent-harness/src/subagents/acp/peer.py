"""Unix ACP conformance peer with one retained descendant."""

import json
import subprocess
import sys


def read():
    return json.loads(sys.stdin.readline())


def send(**frame):
    print(json.dumps({"jsonrpc": "2.0", **frame}), flush=True)


def update(kind, **fields):
    send(method="session/update", params={
        "sessionId": "root", "update": {"sessionUpdate": kind, **fields},
    })


hello = read()
version = hello["params"]["protocolVersion"]
assert type(version) is int and version == 1
boundary = {"owlagent": {"orderedPromptBoundary": True}}
assert hello["params"]["_meta"]["owlagent"]["orderedPromptBoundary"] is True
send(id=hello["id"], result={
    "protocolVersion": 1, "agentCapabilities": {"loadSession": True}, "_meta": boundary,
})
load = read()
assert load["method"] == "session/load"
update("agent_message_chunk", content={"type": "text", "text": "historical"})
send(id=load["id"], result={})

prompt = read()
assert prompt["method"] == "session/prompt"
for request in ("first", "second"):
    send(id=request, method="session/request_permission", params={
        "sessionId": "root", "toolCall": {"toolCallId": request},
        "options": [{"optionId": "yes", "name": "Allow", "kind": "allow_once"}],
    })
assert read() == {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "root"}}
replies = [read(), read()]
assert {frame["id"] for frame in replies} == {"first", "second"}
assert all(frame["result"] == {"outcome": {"outcome": "cancelled"}} for frame in replies)
send(id="late", method="fs/read_text_file", params={"sessionId": "root", "path": "/late"})
assert "error" in read()
update("usage_update", used=100, size=1000, cost={"amount": 1, "currency": "USD"})
previous = prompt["id"]
send(id=previous, result={"stopReason": "cancelled", "_meta": boundary})

prompt = read()
assert prompt["method"] == "session/prompt"
stale = {"owlagent": {"promptRequestId": previous}}
send(method="session/update", params={
    "sessionId": "root", "_meta": stale,
    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "stale"}},
})
send(id="stale", method="fs/read_text_file", params={"sessionId": "root", "path": "/stale", "_meta": stale})
assert "error" in read()
send(id="standard", method="fs/read_text_file", params={"sessionId": "root", "path": "/next"})
assert read()["result"] == {"content": "next"}
update("agent_message_chunk", content={"type": "text", "text": "next"})
child = subprocess.Popen([
    sys.executable,
    "-c",
    """
import pathlib
import sys
import time

marker = pathlib.Path(sys.argv[1])
trigger = marker.with_suffix(".trigger")
print("ready", flush=True)
end = time.monotonic() + 10
while time.monotonic() < end:
    if trigger.exists():
        marker.touch()
        break
    time.sleep(.02)
""",
    sys.argv[1],
], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
assert child.stdout.readline() == b"ready\n"
send(id=prompt["id"], result={"stopReason": "end_turn"})
assert sys.stdin.read() == ""
