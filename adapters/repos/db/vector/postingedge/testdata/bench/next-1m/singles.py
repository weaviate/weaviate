# Reads the cells of the next branch at 1M (grow.json, points.json, heap.json)
# and prints them against the cell with the levers off.
import json, sys
root, cells = sys.argv[1], sys.argv[2].split(",")
rows = {}
for c in cells:
    g = json.load(open("%s/%s/grow.json" % (root, c)))
    p = json.load(open("%s/%s/points.json" % (root, c)))
    h = json.load(open("%s/%s/heap.json" % (root, c)))
    pts = {pt["target"]: pt for pt in p["points"]}
    tried = {}
    for t in p["tried"]:
        tried[t["ef"]] = t
    st = g["stats"]
    rows[c] = dict(
        # The seconds are those of the inserts after the base, and the
        # vectors of the base are not among those inserts: the table of
        # the base in the report counts so. Until 2026-11-29 12:45 this
        # divided every vector, the base among them: 1.0 % over, at 1M.
        ips=(g["inserted"] - g["base"]) / g["seconds"], secs=g["seconds"], p95=pts[0.95], p99=pts[0.99], tried=tried,
        postings=p["livePostings"], splits=g["meta"]["splits"], keys=g["meta"]["keys"], heap=h,
        budget=sum(s.get("rowWritesBudget", 0) for s in g["stretches"]), stats=st)
off = rows[cells[0]]
print("%-11s %8s %7s | %4s %7s %7s %7s | %4s %7s %7s %7s | %6s %6s" % (
    "cell", "ins/s", "vs off", "ef", "recall", "loads", "vs off", "ef", "recall", "loads", "vs off", "posts", "splits"))
for c in cells:
    r = rows[c]
    print("%-11s %8.1f %+6.1f%% | %4d %7.4f %7.2f %+6.2f%% | %4d %7.4f %7.2f %+6.2f%% | %6d %6d" % (
        c, r["ips"], 100 * (r["ips"] / off["ips"] - 1),
        r["p95"]["ef"], r["p95"]["recall"], r["p95"]["loads"], 100 * (r["p95"]["loads"] / off["p95"]["loads"] - 1),
        r["p99"]["ef"], r["p99"]["recall"], r["p99"]["loads"], 100 * (r["p99"]["loads"] / off["p99"]["loads"] - 1),
        r["postings"], r["splits"]))
print()
print("heap keys:", list(off["heap"].keys()))
for c in cells:
    print("%-11s" % c, {k: v for k, v in rows[c]["heap"].items() if isinstance(v, (int, float))})
print()
efs = sorted(set.intersection(*[set(rows[c]["tried"]) for c in cells]))
print("at equal ef (every cell tried it): recall and loads")
for ef in efs:
    print("ef %4d" % ef, " | ".join("%s %.4f %6.2f" % (c[:9], rows[c]["tried"][ef]["recall"], rows[c]["tried"][ef]["loads"]) for c in cells))
print()
print("every ef from 140 up, by cell")
for c in cells:
    print("%-11s" % c, ", ".join("%d:%.4f/%.2f" % (ef, t["recall"], t["loads"]) for ef, t in sorted(rows[c]["tried"].items()) if ef >= 140))
print()
print("rows written by budget, over the growth:", {c: rows[c]["budget"] for c in cells})
print("split vectors prefetched:", {c: rows[c]["stats"].get("splitVectorsPrefetched") for c in cells})
