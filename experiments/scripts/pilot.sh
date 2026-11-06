#!/usr/bin/env bash
# Calibrate, validate one pair per rho regime, then complete the three-pair pilot.

set -euo pipefail

lab_user="${1:?usage: pilot.sh <lab-user> [1|3]}"
repetitions="${2:-3}"
case "$repetitions" in
    1|3) ;;
    *) echo "repetitions must be 1 or 3" >&2; exit 2 ;;
esac
root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"
mkdir -p experiments/out
exec 9> experiments/out/pilot-session.lock
if ! flock -n 9; then
    echo "another pilot session is already running" >&2
    exit 1
fi

session_dir="experiments/out/pilot-sessions/$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p "$session_dir"
printf '%s\n' "$session_dir" > experiments/out/pilot-latest.txt
uname -r > "$session_dir/kernel-before.txt"
sha256sum experiments/scenarios/{10-pilot-rho-zero,11-pilot-rho-partial,12-pilot-rho-full}.json \
    experiments/scenarios/support/{calibration,warmup}.json experiments/configs/wan.json \
    experiments/analysis/{pilot,credit_stall,fast_to_slow}.py experiments/scripts/pilot.sh \
    > "$session_dir/protocol-sha256.txt"
restore_units=()
: > "$session_dir/restore-units.txt"

cleanup() {
    local result=$?
    set +e
    trap - EXIT
    if ! uname -r > "$session_dir/kernel-after.txt" ||
        ! cmp -s "$session_dir/kernel-before.txt" "$session_dir/kernel-after.txt"; then
        echo "kernel could not be verified unchanged" >&2
        result=1
    fi
    for unit in "${restore_units[@]}"; do
        if ! sudo -n systemctl start "$unit"; then
            echo "failed to restore $unit" >&2
            result=1
        fi
    done
    if [ "$result" -eq 0 ]; then
        printf 'complete\n' > "$session_dir/stage.txt" || result=1
    else
        printf 'failed\n' > "$session_dir/stage.txt"
    fi
    printf '%s\n' "$result" > "$session_dir/exit-status.txt" || result=1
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
    echo "an automatic upgrade is already running" >&2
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
    echo "an automatic upgrade started while its timer was being paused" >&2
    exit 1
fi

run_batch() {
    bin/linux-amd64/labrun -root . -bin-dir bin/linux-amd64 \
        -out "$session_dir/runs" -lab-user "$lab_user" \
        -profile experiments/configs/wan.json "$@"
    sha256sum -c "$session_dir/protocol-sha256.txt" >> "$session_dir/protocol-checks.txt"
}

echo "pilot session: $session_dir"
echo "calibration started: $(date -u +%FT%TZ)"
printf 'calibration\n' > "$session_dir/stage.txt"
run_batch -mode calibrate -repetitions 3
counts=(1)
if [ "$repetitions" = 3 ]; then
    counts+=(3)
fi
for count in "${counts[@]}"; do
    for regime in zero partial full; do
        case "$regime" in
            zero) scenario=10-pilot-rho-zero ;;
            partial) scenario=11-pilot-rho-partial ;;
            full) scenario=12-pilot-rho-full ;;
        esac
        echo "$regime: completing $count paired repetitions at $(date -u +%FT%TZ)"
        printf '%s repetitions=%s\n' "$regime" "$count" > "$session_dir/stage.txt"
        run_batch -scenario "experiments/scenarios/$scenario.json" \
            -policies growth-only,adaptive -repetitions "$count"
        python3 experiments/analysis/pilot.py "$session_dir/runs" \
            --regime "$regime" --repetitions "$count" \
            --output "$session_dir/$regime-pairs-$count.json"
    done
done
python3 experiments/analysis/pilot.py "$session_dir/runs" --repetitions "$repetitions" \
    --output "$session_dir/report.json"
echo "pilot checks passed: $(date -u +%FT%TZ)"
echo "report: $session_dir/report.json"
