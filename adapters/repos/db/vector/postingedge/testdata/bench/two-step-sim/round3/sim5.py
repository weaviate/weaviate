# The gate of the events with the rule of the batch builder, as pre-registered
# in bench-report.md ("Insert en dos tiempos, última simulación: eventos con
# la regla del lote, y su puerta", 2026-11-29), written before any of its
# data existed:
#   quality: the loads of the final index at 0.95 and at 0.99, both, no more
#            than 5 % over those of the batch index of the same size;
#   CPU:     that of the last tenth of the order of arrival, with everything
#            the event does, no more than 1.5 times the stage of edges of
#            the batch builder (1.88 ms a vector at 1M, measured; at 10M, the
#            rule with the routine of the event over a sample, the centroids
#            found outside the clock).
# Usage: python3 -I -B sim5.py --events events.json
#   (--batch batch.json | --batch-loads 20.70,88.87) [--edge-ms 1.88]
import argparse, json

ap = argparse.ArgumentParser()
ap.add_argument("--events", required=True)
ap.add_argument("--batch")
ap.add_argument("--batch-loads")
ap.add_argument("--edge-ms", type=float)
a = ap.parse_args()


def points(scenario):
    out = {p["target"]: p for p in scenario["search"]["points"]}
    return out.get(0.95), out.get(0.99)


def grid(scenario, ef):
    for p in scenario["search"]["grid"]:
        if p["ef"] == ef:
            return p
    return None


def loads(p):
    return "ef %d, %.2f loads" % (p["ef"], p["loads"]) if p else "not reached"


def over(p, ref):
    return 100 * (p["loads"] / ref - 1) if p and ref else float("nan")


res = json.load(open(a.events))
by = {s["name"]: s for s in res["scenarios"]}
today = by["base"]
t95, t99 = points(today)
print("index: %s | %d live postings, rescore %d, %d queries" % (
    res["dir"], res["livePostings"], res["rescore"], res["queries"]))
print("today, the grown index: 0.95 %s | 0.99 %s" % (loads(t95), loads(t99)))

if a.batch:
    b = json.load(open(a.batch))
    bs = {s["name"]: s for s in b["scenarios"]}["base"]
    b95, b99 = points(bs)
    print("the batch index of the same size (%s, %d live postings): 0.95 %s | 0.99 %s | against today %+.1f %% and %+.1f %%" % (
        b["dir"], b["livePostings"], loads(b95), loads(b99), over(b95, t95["loads"]), over(b99, t99["loads"])))
    ref95, ref99 = b95["loads"], b99["loads"]
else:
    ref95, ref99 = (float(x) for x in a.batch_loads.split(","))
    print("the batch index of the same size, given: 0.95 %.2f loads | 0.99 %.2f loads" % (ref95, ref99))


def ms(pair, n):
    return 1e3 * (pair[0] + pair[1]) / n


edge = a.edge_ms
cost = res.get("batchRuleCost")
if cost:
    ten = cost["tenths"][0]
    n = ten["vectorsConnected"]
    routine = ms(ten["scanCpuSeconds"], n)
    print("\nthe rule with the routine of the event, every vector there, one posting of every %d: %d vectors, %.0f postings "
          "and %.0f candidates by code and %.0f exact a vector | CPU a vector: scan %.3f ms (system %.3f), the centroids "
          "apart %.3f ms" % (cost["onePostingOfEvery"], n, ten["postingsLookedAt"] / n, ten["candidatesScoredByCode"] / n,
                             ten["exactDistances"] / n, routine, 1e3 * ten["scanCpuSeconds"][1] / n,
                             ms(ten["centroidSearchCpuSeconds"], n)))
    if edge:
        print("  against the stage of edges of the batch builder, %.2f ms: %+.1f %% (said if over 15 %%)" % (
            edge, 100 * (routine / edge - 1)))
    else:
        edge = routine
        print("  it is the reference of the stage of edges at this size: %.3f ms" % edge)
if not edge:
    print("no reference for the CPU")

for name, s in by.items():
    if name == "base":
        continue
    p95, p99 = points(s)
    run = s.get("batchRuleEvents")
    print("\n%s: %d edges, %d vectors with none" % (name, s["edges"], s["vectorsWithNoEdge"]))
    print("  0.95 %s | 0.99 %s" % (loads(p95), loads(p99)))
    o95, o99 = over(p95, ref95), over(p99, ref99)
    inside = p95 is not None and p99 is not None and o95 <= 5 and o99 <= 5
    print("  against the batch index: %+.1f %% and %+.1f %% (the gate: +5 %% or less, both): %s" % (
        o95, o99, "inside" if inside else "OUT"))
    print("  against today: %+.1f %% and %+.1f %%" % (over(p95, t95["loads"]), over(p99, t99["loads"])))
    for ef in (20, 160):
        g, tg = grid(s, ef), grid(today, ef)
        if g and tg:
            print("  ef %d: recall %.4f with %.2f loads (today %.4f with %.2f)" % (
                ef, g["recall"], g["loads"], tg["recall"], tg["loads"]))
    if not run:
        c = s.get("events")
        if c and c.get("vectorsConnected"):
            print("  %.3f ms of CPU a vector, %.0f candidates by code and %.0f exact (the pass of the simulator, not the "
                  "routine of the event)" % (1e3 * c["cpuSeconds"] / c["vectorsConnected"],
                                             c["candidatesScoredByCode"] / c["vectorsConnected"],
                                             c["exactDistances"] / c["vectorsConnected"]))
        continue
    print("  %s, %d postings and %d exact a vector%s" % (
        run["mode"], run["postingsAVectorLooksAt"], run["comparedExactlyAVector"],
        ", an event every %d pending" % run["pendingAnEvent"] if run.get("pendingAnEvent") else ""))
    print("  tenth  vectors  postings  by code  exact  edges  entered | CPU a vector, ms: centroids  scan  write  all  (system)")
    tot = {}
    for ten in run["tenths"]:
        n = ten["vectorsConnected"]
        parts = [ms(ten[k], n) for k in ("centroidSearchCpuSeconds", "scanCpuSeconds", "writeCpuSeconds")]
        system = 1e3 * sum(ten[k][1] for k in ("centroidSearchCpuSeconds", "scanCpuSeconds", "writeCpuSeconds")) / n
        print("  %5d  %7d  %8.0f  %7.0f  %5.0f  %5.2f  %7.2f | %27.3f  %5.3f  %5.3f  %5.3f  (%.3f)" % (
            ten["tenth"], n, ten["postingsLookedAt"] / n, ten["candidatesScoredByCode"] / n, ten["exactDistances"] / n,
            ten["ownEdges"] / n, ten["inverseEdges"] / n, parts[0], parts[1], parts[2], sum(parts), system))
        for c in ten["byEventSize"]:
            t = tot.setdefault(c["pendingAnEvent"], {"events": 0, "loads": 0, "exact": 0, "rows": 0, "n": 0})
            t["events"] += c["events"]
            t["loads"] += c["postingsLoaded"]
            t["exact"] += c["exactVectorsDistinct"]
            t["rows"] += c["postingsWithAListEntered"]
            t["n"] += n
    last = run["tenths"][-1]
    n = last["vectorsConnected"]
    all_last = sum(ms(last[k], n) for k in ("centroidSearchCpuSeconds", "scanCpuSeconds", "writeCpuSeconds"))
    if edge:
        ratio = all_last / edge
        print("  CPU of the last tenth: %.3f ms a vector, %.2f times the stage of edges (%.3f ms; the gate: 1.5 or less): %s" % (
            all_last, ratio, edge, "inside" if ratio <= 1.5 else "OUT"))
        print("  the gate, quality and CPU: %s" % ("PASSES" if inside and ratio <= 1.5 else "does not pass"))
    for size, t in sorted(tot.items()):
        print("  events of %d pending, over the ten tenths: %d events of %.1f vectors, a vector: %.2f postings loaded, "
              "%.1f exact vectors read, %.2f postings with a list entered" % (
                  size, t["events"], t["n"] / t["events"], t["loads"] / t["n"], t["exact"] / t["n"], t["rows"] / t["n"]))
    for c in last["byEventSize"]:
        print("  events of %d pending, the last tenth: %d events of %.1f vectors, a vector: %.2f postings loaded, %.1f "
              "exact vectors read, %.2f postings with a list entered" % (
                  c["pendingAnEvent"], c["events"], n / c["events"], c["postingsLoaded"] / n,
                  c["exactVectorsDistinct"] / n, c["postingsWithAListEntered"] / n))
    # Aside, the user's amendment: the most recent left pending on notices,
    # against this same index with every vector connected; next to it, the
    # same over the index of today in this run.
    for left in run.get("mostRecentLeftPending", []):
        l95, l99 = points(left)
        share = 100 * left["pendingShare"]
        o95, o99 = over(l95, p95["loads"] if p95 else None), over(l99, p99["loads"] if p99 else None)
        holds = l95 is not None and l99 is not None and o95 <= 5 and o99 <= 10
        line = "  the %.0f %% most recent left pending on notices: 0.95 %s | 0.99 %s | against this index connected %+.1f %% and %+.1f %% (5 and 10 %%): %s" % (
            share, loads(l95), loads(l99), o95, o99, "holds" if holds else "does NOT hold")
        twin = by.get("provn:%d:16" % round(share))
        if twin:
            w95, w99 = points(twin)
            line += " | over the index of today: %+.1f %% and %+.1f %%" % (over(w95, t95["loads"]), over(w99, t99["loads"]))
        print(line)
