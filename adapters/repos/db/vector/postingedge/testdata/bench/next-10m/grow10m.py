# Reads two growths of 10M by TestNightGrow (grow.json), the base's and the
# next branch's, and prints the inserts a second of each by million of
# vectors and in all, and what each wrote by the budget.
import json, sys

def load(path):
    g = json.load(open(path))
    st = g["stretches"]
    return g, st

def at(st, inserted):
    """The seconds of the growth at which so many vectors were in, between two stretches."""
    prev = (st[0]["inserted"], st[0]["seconds"])
    if inserted <= prev[0]:
        return prev[1] * inserted / max(prev[0], 1)
    for s in st[1:]:
        cur = (s["inserted"], s["seconds"])
        if inserted <= cur[0]:
            return prev[1] + (cur[1] - prev[1]) * (inserted - prev[0]) / max(cur[0] - prev[0], 1)
        prev = cur
    return None

names = sys.argv[1::2]
paths = sys.argv[2::2]
runs = [load(p) for p in paths]
for name, (g, st) in zip(names, runs):
    last = st[-1]
    print("%-6s %d of %d in, %.0f s of inserts: %.1f a second | done %s | levers %s | first stretch %s, last %s | "
          "%d splits, %d postings given out, %d rows by the budget, %.1f GB on disk" % (
              name, g["inserted"], g["rows"], g["seconds"], g["inserted"] / max(g["seconds"], 1e-9), g.get("done"),
              g.get("levers"), st[0]["at"], last["at"], last["splits"], last["postingsGivenOut"],
              last["rowWritesBudget"], last["dirBytes"] / 1e9))
print()
print("by million of vectors, inserts a second: " + " | ".join(names) + " | the second over the first")
step = 1000000
top = min(st[-1]["inserted"] for _, st in runs)
m = step
while m <= top:
    row = []
    for _, st in runs:
        a, b = at(st, m - step), at(st, m)
        row.append(step / (b - a))
    print("  %2d M  " % (m // step) + "  ".join("%7.1f" % v for v in row) + ("  %+6.1f %%" % (100 * (row[1] / row[0] - 1)) if len(row) > 1 else ""))
    m += step
if len(runs) > 1:
    a = [at(st, top) - at(st, runs[0][0]["base"]) for _, st in runs]
    n = top - runs[0][0]["base"]
    print("  from the base to %d: %.1f and %.1f a second: %+.1f %%" % (top, n / a[0], n / a[1], 100 * (a[0] / a[1] - 1)))
