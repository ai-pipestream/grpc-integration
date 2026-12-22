#!/usr/bin/env bash
# Runs an MCP image with connector tool jars in /opt/mcp/ext and calls one of
# their tools over Streamable HTTP, to check that the jars load on the image's
# lib/ runtime (protobuf, grpc, MCP SDK).
#
# Usage: scripts/mcp-image-tool-call.sh IMAGE EXT_DIR TOOL [ARGUMENTS_JSON]
#   IMAGE           an image built from Dockerfile.mcp
#   EXT_DIR         a directory of jars to mount read-only at /opt/mcp/ext
#   TOOL            the tool to call, such as confluence_list_spaces
#   ARGUMENTS_JSON  the tool arguments, default {}
#
# Passes when tools/list names TOOL and tools/call answers (a result or a
# JSON-RPC error, such as UNAVAILABLE when no backend runs) within 20 s with
# no class initialization error in the server log. Fails on a call that does
# not answer, or on ExceptionInInitializerError, ProtobufRuntimeVersionException,
# NoClassDefFoundError, NoSuchMethodError or AbstractMethodError in the log.
# The server is published on localhost only and runs with GRPC_SECURITY=plaintext,
# without tokens.
# Needs docker, python3 and a free localhost port (MCP_E2E_PORT, default 18090).
set -euo pipefail
if [[ $# -lt 3 || $# -gt 4 ]]; then
  echo "usage: $0 IMAGE EXT_DIR TOOL [ARGUMENTS_JSON]" >&2
  exit 2
fi
image=$1
ext=$(cd -- "$2" && pwd)
tool=$3
arguments=${4:-'{}'}
port=${MCP_E2E_PORT:-18090}
name="mcp-e2e-$$-${RANDOM}"
cleanup() {
  docker logs "$name" > "${TMPDIR:-/tmp}/$name.log" 2>&1 || true
  docker rm -f "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker image inspect --format 'image={{.Id}}' "$image"
ls -1 "$ext"
docker run -d --name "$name" -p "127.0.0.1:${port}:8090" -v "$ext:/opt/mcp/ext:ro" \
  -e GRPC_SECURITY=plaintext "$image" >/dev/null
answered=0
python3 -I - "http://127.0.0.1:${port}/mcp" "$tool" "$arguments" <<'PYTHON' || answered=$?
import json
import sys
import time
import urllib.error
import urllib.request

url, tool, arguments = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}


def rpc(body, session=None, timeout=20):
    h = dict(headers)
    if session:
        h["Mcp-Session-Id"] = session
    request = urllib.request.Request(url, data=json.dumps(body).encode(), headers=h)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        text = response.read().decode()
        session = response.headers.get("Mcp-Session-Id") or session
    for line in text.splitlines():
        if line.startswith("data:"):
            text = line[5:]
    return (json.loads(text) if text.strip() else None), session


for attempt in range(60):
    try:
        init, session = rpc({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "mcp-image-tool-call", "version": "1"}}}, timeout=5)
        break
    except (urllib.error.URLError, ConnectionError):
        time.sleep(1)
else:
    sys.exit("the MCP endpoint did not answer initialize within 60 s")
rpc({"jsonrpc": "2.0", "method": "notifications/initialized"}, session)
listed, _ = rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}, session)
names = [t["name"] for t in listed["result"]["tools"]]
print("tools/list:", len(names), "tools")
if tool not in names:
    sys.exit(f"tools/list does not name {tool}: {names}")
try:
    called, _ = rpc({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                     "params": {"name": tool, "arguments": arguments}}, session)
except TimeoutError:
    sys.exit(f"tools/call {tool} did not answer within 20 s")
print("tools/call:", json.dumps(called)[:300])
PYTHON
log=$(docker logs "$name" 2>&1 || true)
bad=$(grep -E 'ExceptionInInitializerError|ProtobufRuntimeVersionException|NoClassDefFoundError|NoSuchMethodError|AbstractMethodError' <<<"$log" || true)
if [[ -n "$bad" ]]; then
  echo "server log shows a linkage or class initialization error:" >&2
  echo "$bad" | head -5 >&2
  exit 1
fi
if (( answered != 0 )); then
  exit "$answered"
fi
echo "mcp-image-tool-call: $tool answered, no class initialization error"
