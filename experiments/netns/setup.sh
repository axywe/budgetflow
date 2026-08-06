#!/usr/bin/env bash
# Build the network namespace topology of the testbed.
#
# Linux only, requires root:
#
#   sudo ./setup.sh up
#   sudo ./setup.sh down
#
#   ns-agent  10.10.1.1/24 --- veth --- 10.10.1.2/24  ns-gateway
#   ns-gateway 10.10.2.1/24 --- veth --- 10.10.2.2/24 ns-target
#
# The shaping is applied to the veth interfaces of the first pair, so that only
# the tunnel path carries the emulated delay and bandwidth, while the gateway
# to target path stays local.

set -euo pipefail

AGENT_NS=ns-agent
GATEWAY_NS=ns-gateway
TARGET_NS=ns-target

up() {
    ip netns add "$AGENT_NS"
    ip netns add "$GATEWAY_NS"
    ip netns add "$TARGET_NS"

    ip link add veth-agent type veth peer name veth-gw
    ip link add veth-gw2 type veth peer name veth-target

    ip link set veth-agent netns "$AGENT_NS"
    ip link set veth-gw netns "$GATEWAY_NS"
    ip link set veth-gw2 netns "$GATEWAY_NS"
    ip link set veth-target netns "$TARGET_NS"

    ip netns exec "$AGENT_NS" ip addr add 10.10.1.1/24 dev veth-agent
    ip netns exec "$GATEWAY_NS" ip addr add 10.10.1.2/24 dev veth-gw
    ip netns exec "$GATEWAY_NS" ip addr add 10.10.2.1/24 dev veth-gw2
    ip netns exec "$TARGET_NS" ip addr add 10.10.2.2/24 dev veth-target

    for ns in "$AGENT_NS" "$GATEWAY_NS" "$TARGET_NS"; do
        ip netns exec "$ns" ip link set lo up
    done
    ip netns exec "$AGENT_NS" ip link set veth-agent up
    ip netns exec "$GATEWAY_NS" ip link set veth-gw up
    ip netns exec "$GATEWAY_NS" ip link set veth-gw2 up
    ip netns exec "$TARGET_NS" ip link set veth-target up

    ip netns exec "$TARGET_NS" ip route add 10.10.1.0/24 via 10.10.2.1
    ip netns exec "$AGENT_NS" ip route add 10.10.2.0/24 via 10.10.1.2
    ip netns exec "$GATEWAY_NS" sysctl -q -w net.ipv4.ip_forward=1

    echo "namespaces ready; shape the tunnel path with:"
    echo "  ip netns exec $AGENT_NS   ../scripts/netem.sh apply veth-agent ../configs/wan.json"
    echo "  ip netns exec $GATEWAY_NS ../scripts/netem.sh apply veth-gw    ../configs/wan.json"
}

down() {
    for ns in "$AGENT_NS" "$GATEWAY_NS" "$TARGET_NS"; do
        ip netns delete "$ns" 2>/dev/null || true
    done
    echo "namespaces removed"
}

case "${1:-}" in
up) up ;;
down) down ;;
*)
    echo "usage: $0 up|down" >&2
    exit 2
    ;;
esac
