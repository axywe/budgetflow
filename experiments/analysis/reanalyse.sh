#!/bin/sh
# Rebuild analysis.json for a run tree with the current metric set, into a
# shadow tree, leaving the original attempts untouched.
#
# Needed when comparing against runs recorded before a metric existed: the
# stored analysis.json of an older batch has no commitment fields, while the
# event logs it was derived from do. Re-analysis reads only those logs, so it
# adds the metric without re-running anything on the lab.
#
# usage: reanalyse.sh <inputs-dir> <new-shadow-dir> [task-map-root]

set -e

SRC=${1:-}
DST=${2:-}
MAPS=${3:-}

if [ -z "$SRC" ] || [ -z "$DST" ]; then
    echo "usage: $0 <inputs-dir> <new-shadow-dir> [task-map-root]" >&2
    exit 2
fi
if [ -e "$DST" ]; then
    echo "shadow destination already exists; choose a new directory" >&2
    exit 1
fi
python3 - "$SRC" "$DST" <<'PY'
from pathlib import Path
import sys
source, destination = (Path(value).resolve() for value in sys.argv[1:])
if destination == source or source in destination.parents:
    raise SystemExit("shadow destination must be outside the immutable source tree")
PY

count=0
for attempt in "$SRC"/*/rep-*/attempt-*; do
    [ -d "$attempt" ] || continue
    [ -f "$attempt/analysis.json" ] || continue
    if ! python3 - "$attempt/manifest.json" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    valid = json.load(source).get("status") == "valid"
raise SystemExit(0 if valid else 1)
PY
    then
        continue
    fi

    rel=${attempt#"$SRC"/}
    out="$DST/$rel"
    mkdir -p "$out"
    cp "$attempt/manifest.json" "$out/manifest.json"

    budget=$(python3 - "$attempt/input-config.json" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    print(json.load(source)["Budget"])
PY
    )

    set -- -mode run \
        -scenario "$attempt/input-scenario.json" \
        -records "$attempt/records.jsonl" \
        -events "$attempt/agent.jsonl" \
        -events "$attempt/gateway.jsonl" \
        -agent-status "$attempt/agent-status.jsonl" \
        -gateway-status "$attempt/gateway-status.jsonl" \
        -budget "$budget" -output "$out/analysis.json"
    if [ -n "$MAPS" ]; then
        mapping="$MAPS/$rel/task-streams.json"
        [ -f "$mapping" ] || { echo "missing verified task mapping: $mapping" >&2; exit 1; }
        cp "$mapping" "$out/task-streams.json"
        set -- "$@" -task-streams "$out/task-streams.json"
    fi
    bin/analyze "$@" > /dev/null
    count=$((count + 1))
done

echo "re-analysed $count attempts into $DST"
