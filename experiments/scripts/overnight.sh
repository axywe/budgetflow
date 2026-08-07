#!/usr/bin/env bash
# Run a queue of batches back to back, detached from any SSH session, so the
# laptop that started it can be closed. Launched by deploy/lab.sh overnight.
#
# Batches are ordered by value: if the queue is interrupted, the most important
# results are already on disk. A failing batch does not stop the queue.

set -u

lab_user="${1:?usage: overnight.sh <lab-user>}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

run() {
    echo "=== $(date -Is)  START   $*"
    bin/linux-amd64/labrun -root . -bin-dir bin/linux-amd64 -lab-user "$lab_user" "$@"
    echo "=== $(date -Is)  EXIT $?  $*"
    echo
}

echo "=== $(date -Is)  QUEUE START"
echo

# Priority 3 of proposal §21.1, run first because it answers an open question:
# with WAN RTT unchanged, what survives when the shared budget stops binding?
run -repetitions 20 -budget 4MiB

# Priority 2, §12.1 local sensitivity, one factor at a time. Never a Cartesian
# sweep, and never retuned to make a configuration look favourable.
run -repetitions 5 -min-window 32KiB
run -repetitions 5 -min-window 128KiB

# T_slow and the growth gate only change the adaptive policy, so the static
# baselines are omitted; growth-only stays as the paired comparison.
run -repetitions 5 -policies growth-only,adaptive -slow-rtt-factor 1
run -repetitions 5 -policies growth-only,adaptive -slow-rtt-factor 4
run -repetitions 5 -policies growth-only,adaptive -growth-gate 1
run -repetitions 5 -policies growth-only,adaptive -growth-gate 3

echo "=== $(date -Is)  QUEUE COMPLETE"
