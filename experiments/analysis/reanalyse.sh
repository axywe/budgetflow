#!/bin/sh
# Rebuild analysis.json for a run tree with the current metric set, into a
# shadow tree, leaving the original attempts untouched.
#
# Needed when comparing against runs recorded before a metric existed: the
# stored analysis.json of an older batch has no commitment fields, while the
# event logs it was derived from do. Re-analysis reads only those logs, so it
# adds the metric without re-running anything on the lab.
#
# usage: reanalyse.sh <inputs-dir> <shadow-dir>

set -e

SRC=$1
DST=$2

if [ -z "$SRC" ] || [ -z "$DST" ]; then
    echo "usage: $0 <inputs-dir> <shadow-dir>" >&2
    exit 2
fi

count=0
for attempt in "$SRC"/*/rep-*/attempt-*; do
    [ -d "$attempt" ] || continue
    [ -f "$attempt/analysis.json" ] || continue

    rel=${attempt#"$SRC"/}
    out="$DST/$rel"
    mkdir -p "$out"
    cp "$attempt/manifest.json" "$out/manifest.json"

    budget=$(python3 -c "import json;print(json.load(open('$attempt/input-config.json'))['Budget'])")

    bin/analyze -mode run \
        -scenario "$attempt/input-scenario.json" \
        -records "$attempt/records.jsonl" \
        -events "$attempt/agent.jsonl" \
        -events "$attempt/gateway.jsonl" \
        -agent-status "$attempt/agent-status.jsonl" \
        -gateway-status "$attempt/gateway-status.jsonl" \
        -budget "$budget" \
        -output "$out/analysis.json" > /dev/null
    count=$((count + 1))
done

echo "re-analysed $count attempts into $DST"
