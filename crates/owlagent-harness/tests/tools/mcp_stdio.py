"""Local process fixture for the MCP stdio transport."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time


URI, SKILL, TAMPERED, MODE = sys.argv[1:]
DESCENDANT = """
from pathlib import Path
import signal

def stop(_signum, _frame):
    Path('descendant-stopped').touch()
    raise SystemExit(0)

signal.signal(signal.SIGTERM, stop)
Path('descendant-started').touch()
while True:
    signal.pause()
"""
subprocess.Popen([sys.executable, "-c", DESCENDANT])
for _ in range(200):
    if Path("descendant-started").exists():
        break
    time.sleep(0.01)
else:
    raise RuntimeError("fixture descendant did not start")

SCHEMA = {"type": "object", "properties": {}, "additionalProperties": False}
ENTRY = {
    "uri": URI,
    "frontmatter": {"name": "fixture", "description": "Fixture skill"},
    "resources": [
        {
            "uri": URI,
            "size": len(SKILL.encode()),
            "digest": "sha256:" + hashlib.sha256(SKILL.encode()).hexdigest(),
        }
    ],
}
CACHE = {"resultType": "complete", "ttlMs": 0, "cacheScope": "private"}

with Path("wire.ndjson").open("w", encoding="utf-8", buffering=1) as wire:
    for line in sys.stdin:
        wire.write(line)
        request = json.loads(line)
        method = request["method"]
        if method == "server/discover":
            result = {
                **CACHE,
                "supportedVersions": ["2026-07-28"],
                "capabilities": {
                    "tools": {},
                    "resources": {},
                    "extensions": {"io.modelcontextprotocol/skills": {}},
                },
            }
        elif method == "tools/list":
            result = {**CACHE, "tools": [{"name": "native_tool", "inputSchema": SCHEMA}]}
        elif method == "skills/list":
            result = {**CACHE, "skills": [ENTRY]}
        elif method == "skills/get":
            result = {**CACHE, "skill": ENTRY}
        elif method == "resources/read":
            text = SKILL if TAMPERED == "0" else SKILL[:-1] + "!"
            result = {**CACHE, "contents": [{"uri": URI, "text": text}]}
        elif method == "tools/call" and MODE == "rpc_error":
            error = {"code": -32000, "message": "hidden-rpc-message", "data": "hidden-rpc-data"}
            print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "error": error}), flush=True)
            continue
        elif method == "tools/call" and MODE in ("audience", "hidden", "tool_error"):
            private = [
                {"type": "text", "text": "hidden-user", "annotations": {"audience": ["user"]}},
                {"type": "text", "text": "hidden-empty", "annotations": {"audience": []}},
                {"type": "text", "text": "hidden-type", "annotations": {"audience": "assistant"}},
                {"type": "text", "text": "hidden-mixed", "annotations": {"audience": ["assistant", False]}},
            ]
            public = [
                {"type": "text", "text": "public-first", "_meta": "hidden-block"},
                {"type": "text", "text": "public-assistant", "annotations": {"audience": ["assistant"]}},
                {
                    "type": "resource",
                    "annotations": {"audience": ["user", "assistant"], "extra": "hidden-annotations"},
                    "resource": {"uri": URI, "text": "public-resource", "_meta": "hidden-resource"},
                },
            ]
            result = {**CACHE, "content": private, "isError": MODE == "tool_error", "_meta": "hidden-top"}
            if MODE != "hidden":
                result["content"] = public[:1] + private + public[1:]
                result["structuredContent"] = {"_meta": "business-meta", "uri": "file:///business"}
        elif method == "tools/call" and MODE == "malformed":
            result = {"resultType": "complete", "content": [], "isError": "true"}
        elif method == "tools/call" and "requestState" not in request["params"]:
            result = {
                "resultType": "input_required",
                "requestState": "opaque fixture state",
                "inputRequests": {
                    key: {
                        "method": "elicitation/create",
                        "params": {"mode": "form", "message": "Confirm", "requestedSchema": SCHEMA},
                    }
                    for key in ("confirm", "second")
                },
            }
        elif method == "tools/call":
            result = {"resultType": "complete", "content": [{"type": "text", "text": "success"}]}
        else:
            raise AssertionError(method)
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
