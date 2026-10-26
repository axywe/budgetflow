#!/usr/bin/env bash
# Run the controlled transition pilot or resume its frozen twenty-pair batch.

set -euo pipefail

lab_user="${1:?usage: fast-to-slow.sh <lab-user> [1|20]}"
repetitions="${2:-1}"
case "$repetitions" in
    1|20) ;;
    *) echo "repetitions must be 1 (pilot) or 20 (main batch)" >&2; exit 2 ;;
esac
root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"
mkdir -p experiments/out
exec 9> experiments/out/fast-to-slow-session.lock
if ! flock -n 9; then
    echo "another transition session is already running" >&2
    exit 1
fi

session_dir="experiments/out/fast-to-slow-sessions/$(date -u +%Y%m%dT%H%M%SZ)-${repetitions}-$$"
mkdir -p "$session_dir"
uname -r > "$session_dir/kernel-before.txt"
sha256sum experiments/scenarios/09-fast-to-slow.json \
    experiments/analysis/fast_to_slow.py experiments/analysis/credit_stall.py \
    experiments/scripts/fast-to-slow.sh \
    > "$session_dir/protocol-sha256.txt"
restore_units=()
: > "$session_dir/restore-units.txt"

cleanup() {
    local result=$?
    set +e
    trap - EXIT
    if ! uname -r > "$session_dir/kernel-after.txt"; then
        result=1
    fi
    if ! cmp -s "$session_dir/kernel-before.txt" "$session_dir/kernel-after.txt"; then
        echo "kernel changed during the transition batch" >&2
        result=1
    fi
    for unit in "${restore_units[@]}"; do
        if ! sudo -n systemctl start "$unit"; then
            echo "failed to restore $unit" >&2
            result=1
        fi
    done
    if ! printf '%s\n' "$result" > "$session_dir/exit-status.txt"; then
        result=1
    fi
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
    echo "an automatic upgrade is in progress" >&2
    exit 1
fi
for unit in apt-daily-upgrade.timer unattended-upgrades.service; do
    if systemctl is-active --quiet "$unit"; then
        restore_units+=("$unit")
        printf '%s\n' "$unit" >> "$session_dir/restore-units.txt"
        sudo -n systemctl stop "$unit"
    fi
done
if systemctl is-active --quiet apt-daily-upgrade.service; then
    echo "an automatic upgrade started before the timer was paused" >&2
    exit 1
fi

run_batch() {
    bin/linux-amd64/labrun -root . -bin-dir bin/linux-amd64 \
        -lab-user "$lab_user" \
        -scenario experiments/scenarios/09-fast-to-slow.json \
        -profile experiments/configs/wan.json \
        -policies static-small,static-large,growth-only,adaptive \
        -repetitions "$1"
}

echo "pilot started: $(date -u +%FT%TZ)"
run_batch 1
pilot_inputs=(experiments/out/fast-to-slow/wan/inputs-*/{static-small,static-large,growth-only,adaptive}/rep-001)
python3 experiments/analysis/fast_to_slow.py \
    "${pilot_inputs[@]}" --repetitions 1 > "$session_dir/pilot.json"
if [ "$repetitions" = 20 ]; then
    sha256sum -c "$session_dir/protocol-sha256.txt" > "$session_dir/protocol-check-before-main.txt"
    echo "pilot checks passed; completing twenty paired repetitions"
    run_batch 20
    sha256sum -c "$session_dir/protocol-sha256.txt" > "$session_dir/protocol-check-after-main.txt"
    python3 experiments/analysis/fast_to_slow.py \
        experiments/out/fast-to-slow/wan --repetitions 20 > "$session_dir/report.json"
fi
echo "transition checks passed: $(date -u +%FT%TZ)"
echo "reports: $session_dir"
