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

# RSS is external harness instrumentation only: the measured binaries are
# unchanged, so the input fingerprint is unchanged and these runs would resume
# the existing tree. A separate output root forces fresh collection and leaves
# the reported dataset untouched.
run -repetitions 20 -out experiments/out/rss
run -repetitions 20 -out experiments/out/rss -scenario experiments/scenarios/02-fast-slow.json

echo "=== $(date -Is)  QUEUE COMPLETE"
