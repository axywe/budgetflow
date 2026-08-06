#!/usr/bin/env bash
# Start the whole testbed on the local machine, without network emulation.
#
#   ./run-local-demo.sh adaptive
#
# It starts the demo HTTP server, the slow sink, the gateway and the agent, and
# then leaves a SOCKS5 proxy on 127.0.0.1:1080. Use it to check that a change
# still carries real traffic; the measured experiments run on shaped
# interfaces, see netem.sh.

set -euo pipefail

policy="${1:-adaptive}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
out="${root}/experiments/out/${policy}"
mkdir -p "$out"

cd "$root"
go build -o "${root}/bin/" ./cmd/...

pids=()
cleanup() {
    for pid in "${pids[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
  for pid in "${pids[@]:-}"; do
    wait "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

"${root}/bin/demo-server" -listen 127.0.0.1:9080 &
pids+=($!)

"${root}/bin/slow-sink" -listen 127.0.0.1:9101 -control 127.0.0.1:9102 -chunk 16384 -delay 50ms &
pids+=($!)

"${root}/bin/slow-sink" -listen 127.0.0.1:9103 -chunk 16384 -delay 0s &
pids+=($!)

"${root}/bin/gateway" \
    -listen 127.0.0.1:8443 \
    -policy "$policy" \
  -budget 2MiB \
    -socket-buffer 65536 \
    -events "${out}/gateway.jsonl" \
    -status 1s >"${out}/gateway-status.jsonl" &
pids+=($!)

sleep 1

"${root}/bin/agent" \
    -listen 127.0.0.1:1080 \
    -gateway 127.0.0.1:8443 \
    -ca "${root}/.tls/gateway-cert.pem" \
    -server-name localhost \
    -policy "$policy" \
    -budget 2MiB \
    -socket-buffer 65536 \
    -events "${out}/agent.jsonl" \
    -status 1s >"${out}/agent-status.jsonl" &
pids+=($!)

sleep 1

cat <<EOF
testbed running with policy: ${policy}
  socks5 proxy   127.0.0.1:1080
  demo server    127.0.0.1:9080  (/bulk?size=, /small?size=, POST /upload)
  slow sink      127.0.0.1:9101  (rate control on 127.0.0.1:9102)
  fast sink      127.0.0.1:9103
  event logs     ${out}

examples:
  curl -x socks5h://127.0.0.1:1080 -o /dev/null "http://127.0.0.1:9080/bulk?size=67108864"
  curl -x socks5h://127.0.0.1:1080 -s -o /dev/null -w '%{time_total}\n' "http://127.0.0.1:9080/small"

press Ctrl-C to stop
EOF

wait
