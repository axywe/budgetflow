"""Report how often receive credit is granted and how much each grant carries.

Reads an agent event log and prints the credit-refresh cadence for one stream,
which is what bounds a window-limited transfer.
"""

import json
import statistics
import sys


def main(path, stream_id=1):
    updates = []
    blocked = []
    srtt = []
    for line in open(path):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        name = event.get("event")
        if name == "rtt_sample":
            srtt.append(event["srtt_us"])
        if event.get("stream_id") != stream_id:
            continue
        if name == "window_update":
            updates.append((event["time_ns"], event["limit"]))
        elif name == "stream_blocked":
            blocked.append(event["time_ns"])

    intervals = [
        (b[0] - a[0]) / 1e6 for a, b in zip(updates, updates[1:])
    ]
    grants = [b[1] - a[1] for a, b in zip(updates, updates[1:])]

    print(f"window updates            {len(updates)}")
    print(f"stream_blocked events     {len(blocked)}")
    if srtt:
        print(f"srtt median               {statistics.median(srtt) / 1000:.1f} ms")
    if not intervals:
        return
    print(f"grant interval median     {statistics.median(intervals):.1f} ms")
    print(f"grant interval mean       {statistics.fmean(intervals):.1f} ms")
    print(f"credit per grant median   {statistics.median(grants) / 1024:.1f} KiB")
    print(f"credit per grant mean     {statistics.fmean(grants) / 1024:.1f} KiB")

    total_bytes = updates[-1][1] - updates[0][1]
    span_s = (updates[-1][0] - updates[0][0]) / 1e9
    print(f"implied rate              {total_bytes * 8 / span_s / 1e6:.3f} Mbit/s")
    effective = statistics.fmean(grants) / statistics.fmean(intervals) * 1000
    print(f"effective window          {effective * statistics.median(srtt) / 1e6 / 1024:.1f} KiB")


if __name__ == "__main__":
    main(sys.argv[1])
