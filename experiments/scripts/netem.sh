#!/usr/bin/env bash
# Apply a network profile to an interface with tc.
#
# Linux only. The profile is read from experiments/configs/<name>.json.
#
#   sudo ./netem.sh apply veth-gw experiments/configs/wan.json
#   sudo ./netem.sh clear veth-gw
#
# Delay is applied with netem, the rate limit with tbf below it. Both ends of
# the path have to be shaped for a symmetric RTT: run the script on the two
# interfaces of the veth pair.

set -euo pipefail

usage() {
    echo "usage: $0 apply <interface> <profile.json>" >&2
    echo "       $0 clear <interface>" >&2
    echo "       $0 stats <interface>" >&2
    exit 2
}

json_field() {
    # Minimal JSON field reader; the profiles are flat by design.
    sed -n "s/.*\"$2\"[[:space:]]*:[[:space:]]*\([0-9.]*\).*/\1/p" "$1" | head -n1
}

command -v tc >/dev/null || { echo "tc not found (iproute2 required)" >&2; exit 1; }

action="${1:-}"
iface="${2:-}"
[ -n "$action" ] && [ -n "$iface" ] || usage

case "$action" in
stats)
    tc -s qdisc show dev "$iface"
    ;;
clear)
    tc qdisc del dev "$iface" root 2>/dev/null || true
    echo "cleared shaping on $iface"
    ;;
apply)
    profile="${3:-}"
    [ -f "$profile" ] || usage

    rtt_ms=$(json_field "$profile" rtt_ms)
    jitter_ms=$(json_field "$profile" rtt_jitter_ms)
    bandwidth_mbit=$(json_field "$profile" bandwidth_mbit)
    loss_percent=$(json_field "$profile" loss_percent)
    queue_packets=$(json_field "$profile" queue_packets)
    queue_ms=$(json_field "$profile" queue_ms)

    # netem delay is one way: half of the configured round trip time.
    delay_ms=$(awk -v rtt="${rtt_ms:-0}" 'BEGIN { printf "%.3f", rtt / 2 }')
    jitter_ms=${jitter_ms:-0}
    loss_percent=${loss_percent:-0}
    queue_packets=${queue_packets:-1000}
    # tbf latency bounds the bottleneck queue: limit = rate * latency + burst.
    queue_ms=${queue_ms:-400}

    tc qdisc del dev "$iface" root 2>/dev/null || true
    tc qdisc add dev "$iface" root handle 1: netem \
        delay "${delay_ms}ms" "${jitter_ms}ms" \
        loss "${loss_percent}%" \
        limit "${queue_packets}"

    if [ "${bandwidth_mbit:-0}" != "0" ]; then
        tc qdisc add dev "$iface" parent 1: handle 2: tbf \
            rate "${bandwidth_mbit}mbit" \
            burst 32kbit \
            latency "${queue_ms}ms"
    fi

    echo "applied $(basename "$profile") to $iface: rtt=${rtt_ms}ms bandwidth=${bandwidth_mbit}mbit loss=${loss_percent}% queue=${queue_ms}ms"
    tc -s qdisc show dev "$iface"
    ;;
*)
    usage
    ;;
esac
