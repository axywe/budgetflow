#!/usr/bin/env bash
# Validate one stalled-receiver pair before completing the three-pair batch.

set -euo pipefail

lab_user="${1:?usage: credit-stall.sh <lab-user>}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

session_dir="experiments/out/credit-stall-sessions/$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p "$session_dir"
uname -r > "$session_dir/kernel-before.txt"
restore_units=()

cleanup() {
    local result=$?
    trap - EXIT
    for unit in "${restore_units[@]}"; do
        if ! sudo -n systemctl start "$unit"; then
            echo "failed to restore $unit" >&2
            result=1
        fi
    done
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if pgrep -x labrun >/dev/null; then
    echo "another harness is already running" >&2
    exit 1
fi
if systemctl is-active --quiet apt-daily-upgrade.service; then
    echo "an automatic upgrade is already in progress; wait for it to finish" >&2
    exit 1
fi
for unit in apt-daily-upgrade.timer unattended-upgrades.service; do
    if systemctl is-active --quiet "$unit"; then
        restore_units+=("$unit")
        sudo -n systemctl stop "$unit"
    fi
done
if systemctl is-active --quiet apt-daily-upgrade.service; then
    echo "an automatic upgrade started before the timer was paused; wait for it to finish" >&2
    exit 1
fi

run_batch() {
    bin/linux-amd64/labrun -root . -bin-dir bin/linux-amd64 \
        -lab-user "$lab_user" \
        -scenario experiments/scenarios/08-stalled-receiver.json \
        -profile experiments/configs/wan.json \
        -policies growth-only,adaptive -repetitions "$1"
}

echo "pilot started: $(date -u +%FT%TZ)"
run_batch 1
python3 experiments/analysis/credit_stall.py \
    experiments/out/stalled-receiver/wan --repetitions 1 \
    > "$session_dir/pilot.json"
echo "pilot mechanism checks passed; completing three paired repetitions"
run_batch 3
python3 experiments/analysis/credit_stall.py \
    experiments/out/stalled-receiver/wan --repetitions 3 \
    > "$session_dir/report.json"
uname -r > "$session_dir/kernel-after.txt"
if ! cmp -s "$session_dir/kernel-before.txt" "$session_dir/kernel-after.txt"; then
    echo "kernel changed during the validation batch" >&2
    exit 1
fi
echo "batch and mechanism checks passed: $(date -u +%FT%TZ)"
echo "report: $session_dir/report.json"
