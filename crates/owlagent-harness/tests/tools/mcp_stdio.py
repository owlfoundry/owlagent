"""Local process fixture for the MCP stdio transport."""

import base64
import hashlib
import zlib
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
        if method == "initialize":
            assert MODE.startswith("legacy")
            result = {"protocolVersion": request["params"]["protocolVersion"], "capabilities": {"tools": {}}, "serverInfo": {"name": "fixture", "version": "1"}}
        elif method == "notifications/initialized":
            assert "id" not in request
            continue
        elif method == "server/discover" and MODE == "offline":
            break
        elif method == "server/discover" and MODE in ("bad_json", "oversize"):
            print("{" if MODE == "bad_json" else "x" * 300000, flush=True)
            break
        elif method == "server/discover" and MODE == "invalid":
            result = {"capabilities": {}}
        elif method == "server/discover":
            if MODE in ("apps", "apps_invalid_media"):
                caps = request["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"]
                assert caps["extensions"]["io.modelcontextprotocol/ui"] == {
                    "mimeTypes": ["text/html;profile=mcp-app"]
                }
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
            tools = [{"name": "native_tool", "description": "Fixture screenshot", "inputSchema": SCHEMA}]
            if MODE in ("legacy", "layer", "screenshot", "apps", "apps_invalid_media"):
                tools[0]["_meta"] = {"ui": {"visibility": ["app", "model"]}}
                if MODE in ("apps", "apps_invalid_media"):
                    tools[0]["_meta"]["ui"]["resourceUri"] = "ui://fixture/view.html"
                for key, visibility in [("hidden", ["app"]), ("invalid", ["model", 1]), ("empty", [])]:
                    tools.append({"name": key, "inputSchema": SCHEMA, "_meta": {"ui": {"visibility": visibility}}})
            result = {"tools": tools} if MODE.startswith("legacy") else {**CACHE, "tools": tools}
        elif method == "skills/list":
            result = {**CACHE, "skills": [ENTRY]}
        elif method == "skills/get":
            result = {**CACHE, "skill": ENTRY}
        elif method == "resources/list" and MODE == "apps":
            result = {**CACHE, "resources": [{"uri": "ui://fixture/view.html", "name": "Fixture"}]}
        elif method == "resources/templates/list" and MODE == "apps":
            result = {**CACHE, "resourceTemplates": [{"uriTemplate": "ui://fixture/{name}", "name": "Fixture"}]}
        elif method == "resources/read" and MODE == "apps":
            result = {**CACHE, "contents": [{"uri": request["params"]["uri"], "text": "<p>Fixture</p>"}]}
        elif method == "tools/call" and MODE == "apps_invalid_media":
            assert request["params"]["name"] == "native_tool"
            result = {**CACHE, "content": [
                {"type": "image", "mimeType": "image/png", "data": "invalid-base64!", "annotations": {"audience": ["assistant"]}},
            ]}
        elif method == "tools/call" and MODE == "apps":
            assert request["params"]["name"] in ("native_tool", "hidden")
            result = {**CACHE, "content": [
                {"type": "text", "text": "public-app-result"},
                {"type": "text", "text": "private-app-result", "annotations": {"audience": ["user"]}},
            ]}
        elif method == "resources/read":
            text = SKILL if TAMPERED == "0" else SKILL[:-1] + "!"
            result = {**CACHE, "contents": [{"uri": URI, "text": text}]}
        elif method == "tools/call" and MODE in ("screenshot", "legacy", "layer"):
            assert request["params"]["name"] == "native_tool"
            result = {"content": [{"type": "text", "text": "fixture done"}]}
            if MODE != "legacy":
                result.update(CACHE)
            if MODE == "screenshot":
                # A valid PNG with a large ancillary text chunk exceeds the generic 64 KiB limit.
                png = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
                text = b"Comment\0" + b"x" * 65536
                chunk = len(text).to_bytes(4, "big") + b"tEXt" + text + zlib.crc32(b"tEXt" + text).to_bytes(4, "big")
                data = base64.b64encode(png[:-12] + chunk + png[-12:]).decode()
                result["content"] += [
                    {"type": "image", "mimeType": "image/png", "data": "private!", "annotations": {"audience": ["user"]}},
                    {"type": "image", "mimeType": "image/png", "data": data},
                ]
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
