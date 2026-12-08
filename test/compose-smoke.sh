#!/usr/bin/env bash
set -euo pipefail
image=${1:?Pass the local image tag to test}
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export PROXY_IMAGE="$image" GZIP_PROXY_UPSTREAM=http://upstream:18100
export PROXY_PORT=0 GZIP_PROXY_ENCODING=auto GZIP_PROXY_DICT=off
export GZIP_PROXY_HTTP_PROXY= GZIP_PROXY_HTTPS_PROXY=
project="gzip-proxy-smoke-$$"
compose=(docker compose -p "$project" -f "$root/compose.yaml" -f "$root/test/compose-smoke.yaml")
# Check the rendered bind settings without exposing a test port to the LAN.
check_bind() {
  local actual
  actual=$("${compose[@]}" config --format json | node -p 'JSON.parse(require("node:fs").readFileSync(0, "utf8")).services.proxy.ports[0].host_ip')
  if [[ "$actual" != "$1" ]]; then
    printf 'Expected host_ip=%s, got %s\n' "$1" "$actual" >&2
    exit 1
  fi
}
PROXY_BIND_IP= check_bind 127.0.0.1
PROXY_BIND_IP=0.0.0.0 check_bind 0.0.0.0
export PROXY_BIND_IP=127.0.0.1

cleanup() {
  if [[ $1 != 0 ]]; then "${compose[@]}" logs --no-color >&2 || true; fi
  "${compose[@]}" down --remove-orphans >/dev/null || true
}
trap 'cleanup "$?"' EXIT
"${compose[@]}" up -d --pull never --wait --wait-timeout 60
address=$("${compose[@]}" port proxy 18091)
[[ "$address" == 127.0.0.1:* ]]
"${compose[@]}" exec -T upstream node -e '
fetch("http://proxy:18091/_gzip/health", {signal: AbortSignal.timeout(3000)})
  .then(async res => { if (!res.ok || (await res.text()) !== "ok\n") process.exitCode = 1 })
  .catch(() => { process.exitCode = 1 })
'
export PROXY_TEST_URL="http://$address"
node --input-type=module -e '
import assert from "node:assert/strict";
const base = process.env.PROXY_TEST_URL;
const health = await fetch(`${base}/_gzip/health`, { signal: AbortSignal.timeout(3000) });
assert.equal(await health.text(), "ok\n");
const payload = JSON.stringify({model: "fixture", messages: [{role: "user", content: "fixture ".repeat(2000)}]});
const result = await fetch(`${base}/v1/messages?stream=true`, {method: "POST", headers: {"content-type": "application/json", authorization: "Bearer fixture"}, body: payload, signal: AbortSignal.timeout(5000)});
assert.equal(result.status, 200);
assert.equal(result.headers.get("content-type"), "text/event-stream");
assert.equal(await result.text(), `data: zstd:${Buffer.byteLength(payload)}\n\ndata: [DONE]\n\n`);
const stats = await fetch(`${base}/_gzip/stats`, { signal: AbortSignal.timeout(3000) }).then(r => r.json());
assert.equal(stats.byEncoding.zstd.compressed, 1);
assert.ok(stats.bytesOut < stats.bytesIn);
console.log("Compose smoke passed: health, loopback binding, zstd decode, credential/query passthrough and SSE.");
'
