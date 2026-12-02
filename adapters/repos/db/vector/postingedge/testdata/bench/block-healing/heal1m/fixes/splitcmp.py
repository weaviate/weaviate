"""The split of the workers' wall time of runs of quality300k.sh, side by side.

    python3 -I -B splitcmp.py q300k/<before> q300k/<after> [...]
"""

import json
import os
import sys

runs = []
for path in sys.argv[1:]:
    d = json.load(open(os.path.join(path, "result.json")))
    h = d["healCounts"]
    t = h["workers"]["timing"]
    wall = t["workerWallNs"] / 1e9
    ns = {k: v / 1e9 for k, v in t["byWorkers"]["ns"].items()}
    runs.append((os.path.basename(path.rstrip("/")), wall, ns, h))

keys = sorted({k for _, _, ns, _ in runs for k in ns}, key=lambda k: -runs[0][2].get(k, 0))
head = "| bucket | " + " | ".join(f"{name} s | {name} %" for name, _, _, _ in runs) + " |"
print(head)
print("|---|" + "---|---|" * len(runs))
for k in keys:
    cells = []
    for _, wall, ns, _ in runs:
        v = ns.get(k, 0)
        cells.append(f"{v:.1f} | {100 * v / wall:.1f}")
    print(f"| {k} | " + " | ".join(cells) + " |")
print("| wall (8 x) | " + " | ".join(f"{wall:.1f} | 100" for _, wall, _, _ in runs) + " |")
for name, _, _, h in runs:
    extra = {k: v for k, v in h.items() if "prefetch" in k.lower()}
    print(name, "blocks", h.get("blocks"), "applied/s?", "pickNs", h.get("pickNs"), extra)
