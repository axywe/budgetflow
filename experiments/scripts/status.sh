#!/usr/bin/env bash
# Report harness progress on the lab. Invoked by deploy/lab.sh status.

set -u

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

echo "lab time   : $(date -Is)"
if pgrep -x labrun >/dev/null 2>&1; then
    echo "harness    : RUNNING"
    pgrep -a labrun | sed 's/^/             /'
else
    echo "harness    : not running"
fi
echo "disk free  : $(df -h --output=avail / | tail -1 | tr -d ' ')"
echo "load       : $(cut -d' ' -f1-3 /proc/loadavg)"

echo
echo "pilot log, last 12 lines:"
if [ -f experiments/out/pilot.log ]; then
    tail -12 experiments/out/pilot.log | sed 's/^/  /'
else
    echo "  (no pilot log yet)"
fi

echo
echo "queue log, last 12 lines:"
if [ -f experiments/out/overnight.log ]; then
    tail -12 experiments/out/overnight.log | sed 's/^/  /'
else
    echo "  (no queue log yet)"
fi

echo
echo "collected runs, by batch:"
find experiments/out -name manifest.json -printf '%h\n' 2>/dev/null |
    sed 's#/[^/]*/rep-[0-9]*/attempt-[0-9]*$##' | sort -u |
    while read -r batch; do
        total=$(find "$batch" -name manifest.json 2>/dev/null | wc -l | tr -d ' ')
        valid=$(grep -rl '"status": "valid"' "$batch" --include=manifest.json 2>/dev/null | wc -l | tr -d ' ')
        printf '  %-58s %3s valid / %3s attempts\n' "${batch#experiments/out/}" "$valid" "$total"
    done
