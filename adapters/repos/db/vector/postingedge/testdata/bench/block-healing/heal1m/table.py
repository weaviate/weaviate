#!/usr/bin/env python3
"""The ingest at 1M with queries, the four indexes side by side.

Reads the JSON of every run of heal1m/chain.sh (TestHeal1MGrow and
TestHeal1MPoints of the posting-edge package, TestHFreshHeal1M of HFresh) and
prints one table, then the prototype's criterion (bench-report.md, "El sanado
por bloques en el índice real", 2 December, with amendment 1 of c5fd2929fc).

    python3 -I -B table.py [RUNS_DIR] [--runs base-a,base-b,next,heal,hfresh]

RUNS_DIR holds one directory per run with its result.json, and, from the
chain, ioreg-before.txt and ioreg-after.txt (the system's cumulative bytes
written, around the process of the ingest).
"""

import json
import os
import sys

DEFAULT_DIR = "/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/runs"
DEFAULT_RUNS = ["base-a", "base-b", "next", "heal", "hfresh"]
TENTHS = ["%d-%d%%" % (10 * i, 10 * (i + 1)) for i in range(10)] + ["settling"]

# Amendment 1: without the second growth of the base, the reference is the six
# growths of next of 29 November (bench-report.md, "next a 1M, las palancas de
# una en una"), loads at 0.95 and at 0.99. They are next's, not the base's.
NEXT_29NOV = {
    0.95: [18.78, 18.42, 18.86, 18.26, 17.32, 18.92],
    0.99: [68.98, 71.08, 68.25, 75.09, 75.13, 79.49],
}


def load(runs_dir, name):
    path = os.path.join(runs_dir, name, "result.json")
    try:
        with open(path) as f:
            run = json.load(f)
    except FileNotFoundError:
        return None
    script = {}
    for which in ("before", "after"):
        try:
            with open(os.path.join(runs_dir, name, "ioreg-%s.txt" % which)) as f:
                script[which] = int(f.read().split()[0])
        except (FileNotFoundError, ValueError, IndexError):
            pass
    run["_script_ioreg"] = script
    return run


def fmt(v, spec):
    if v is None:
        return "-"
    try:
        return format(v, spec)
    except (TypeError, ValueError):
        return str(v)


def phase(run, name):
    for ph in run.get("during") or []:
        if ph["phase"] == name:
            return ph
    return None


def point(run, target):
    after = run.get("after") or {}
    for p in after.get("points") or []:
        if abs(p.get("target", 0) - target) < 1e-9:
            return p if p.get("reached") else None
    return None


# The counters of the posting-edge index that are writes handed to the store
# (growStats), and those of the healing (growHealStats). The two may overlap.
INDEX_WRITES = [
    "memberRow", "memberMap", "memberRouting", "memberVector", "ownEdges", "ownDists", "inverseLists",
    "inverseTombstones", "inverseDistWrites", "splitRowWrites", "splitMapWrites", "splitCentroidWrites",
    "rowWrites", "rowDistWrites", "rowTombstones", "pendingLogWrites", "haloAdded", "haloRows", "haloTrimmed",
]
HEAL_WRITES = ["listsWritten", "marksWritten", "blockPendingLog", "blockRowWrites", "blockJournal"]


def index_bytes(run):
    counters = run.get("indexCounters")
    if not counters:
        return None
    total = sum((counters.get(k) or {}).get("bytes", 0) for k in INDEX_WRITES)
    total += counters.get("journalBytes", 0)
    return total / run["timedVectors"]


def heal_bytes(run):
    counts = run.get("healCounts")
    if not counts:
        return None
    return sum((counts.get(k) or {}).get("bytes", 0) for k in HEAL_WRITES) / run["timedVectors"]


def script_bytes(run):
    s = run["_script_ioreg"]
    if "before" in s and "after" in s:
        return (s["after"] - s["before"]) / run["timedVectors"]
    return None


def table(runs):
    names = [n for n, r in runs]
    rows = []

    def row(label, fn, spec=""):
        cells = []
        for _, r in runs:
            try:
                v = fn(r)
            except (KeyError, TypeError, ZeroDivisionError):
                v = None
            cells.append(fmt(v, spec) if spec else ("-" if v is None else str(v)))
        rows.append((label, cells))

    def sep(label):
        rows.append((label, None))

    hf = dict(runs).get("hfresh")
    sep("the ingest")
    row("vectors timed (base before the clock)", lambda r: "%d (%d)" % (r["timedVectors"], r["base"]))
    row("callers x batch", lambda r: "%d x %d" % (r["callers"], r["batchSize"]))
    row("inserts a second, to the last insert", lambda r: r["insertsPerSecond"], ".0f")
    row("s to the last insert", lambda r: r["insertSeconds"], ".1f")
    row("s to settled", lambda r: r["settledSeconds"], ".1f")
    row("  of them after the last insert", lambda r: r["settledAfterLastInsertSeconds"], ".1f")
    row("  settled by", lambda r: {"the Flush after the last round": "last Flush",
                                   "no recent vector left (healStats)": "no recent",
                                   "the background queues empty (waitForMaintenance)": "queues empty"}.get(
        r["settledBy"], r["settledBy"]) + (" (TIMED OUT)" if r.get("settleTimedOut") else ""))
    if hf:
        row("  settled / HFresh's settled", lambda r: r["settledSeconds"] / hf["settledSeconds"], ".2f")
    row("CPU ms a vector, to settled", lambda r: r["cpuMsPerVector"], ".2f")
    row("CPU ms a vector, to the last insert", lambda r: r["cpuMsPerVectorToLastInsert"], ".2f")
    row("query busy s (in that CPU)", lambda r: r["queryBusySeconds"], ".0f")
    sep("bytes written a vector, start to flushed")
    row("by the process (rusage)", lambda r: r["processBytesWrittenPerVector"], ".0f")
    row("by the system (ioreg, in-process)", lambda r: r["systemBytesWrittenPerVector"], ".0f")
    row("by the system (ioreg, whole process)", script_bytes, ".0f")
    row("index counters (logical)", index_bytes, ".0f")
    row("heal counters (logical, may overlap)", heal_bytes, ".0f")
    sep("queries during the ingest (fixed pace)")
    row("ef / searchProbe, rescore", lambda r: "%s %d%s" % (
        "ef" if r["queryParam"] == "ef" else "probe", r["queryValue"],
        (", r%d" % r["rescoreLimit"]) if r.get("rescoreLimit") else ", r auto"))
    row("pace q/s, queries, skipped", lambda r: "%g, %d, %d" % (r["paceQPS"], r["duringQueries"], r["queriesSkipped"]))
    for t in TENTHS:
        row("recall %s" % t, lambda r, t=t: phase(r, t)["recall"], ".4f")
    for t in TENTHS:
        row("p50 / p99 ms %s" % t, lambda r, t=t: "%.2f / %.2f" % (phase(r, t)["p50ms"], phase(r, t)["p99ms"]))
    for t in TENTHS:
        row("loads %s" % t, lambda r, t=t: phase(r, t)["loads"], ".2f")
    row("in-flight hits, phantoms", lambda r: "%d, %d" % (sum(p["inFlightHits"] for p in r["during"]), r["phantoms"]))
    sep("after settled (the curve)")
    for target in (0.95, 0.99):
        row("%.2f: ef / probe" % target, lambda r, t=target: point(r, t)["value"])
        row("%.2f: recall" % target, lambda r, t=target: point(r, t)["recall"], ".4f")
        row("%.2f: loads" % target, lambda r, t=target: point(r, t)["loads"], ".2f")
        row("%.2f: p50 / p99 ms" % target, lambda r, t=target: "%.2f / %.2f" % (point(r, t)["p50ms"], point(r, t)["p99ms"]))
    row("recall basis", lambda r: r["after"]["recallBasis"])
    row("on disk GB", lambda r: r["dirBytes"] / 1e9, ".2f")

    width = max(len(label) for label, _ in rows)
    col = max(12, max(len(n) for n in names) + 1)
    for label, cells in rows:
        if cells is not None and any(len(c) >= col for c in cells):
            col = max(len(c) for c in cells) + 1
    print("%-*s" % (width, "") + "".join("%*s" % (col, n) for n in names))
    for label, cells in rows:
        if cells is None:
            print("-- " + label)
            continue
        print("%-*s" % (width, label) + "".join("%*s" % (col, c) for c in cells))


def criterion(runs):
    by = dict(runs)
    heal, base_a, hfresh = by.get("heal"), by.get("base-a"), by.get("hfresh")
    print()
    print("-- the criterion (pre-registered, read against base-a)")
    if not heal:
        print("no heal run")
        return
    if hfresh:
        limit = 1.5 * hfresh["settledSeconds"]
        ok = heal["settledSeconds"] <= limit and not heal.get("settleTimedOut")
        print("settled in %.1f s; 1.5 x HFresh's %.1f s = %.1f s: %s" % (
            heal["settledSeconds"], hfresh["settledSeconds"], limit, "meets" if ok else "DOES NOT MEET"))
    else:
        print("no HFresh run: the time half of the criterion cannot be read")
    if base_a:
        for target, tol in ((0.95, 0.05), (0.99, 0.10)):
            h, b = point(heal, target), point(base_a, target)
            if not h or not b:
                print("%.2f: a point is missing" % target)
                continue
            ratio = h["loads"] / b["loads"]
            print("%.2f: heal %.2f loads, base-a %.2f: %+.1f %% (limit +%.0f %%): %s" % (
                target, h["loads"], b["loads"], 100 * (ratio - 1), 100 * tol, "meets" if ratio <= 1 + tol else "DOES NOT MEET"))
    else:
        print("no base-a run: the quality half of the criterion cannot be read")

    print()
    bases = [by[n] for n in ("base-a", "base-b") if by.get(n)]
    if len(bases) == 2:
        print("-- amendment 1: heal's settled loads against the highest and the lowest of the two base growths")
        ref = {t: [point(b, t)["loads"] if point(b, t) else None for b in bases] for t in (0.95, 0.99)}
        label = "base-a, base-b"
    else:
        print("-- amendment 1: no second base growth; the reference is the six growths of NEXT of 29 Nov (not the base)")
        ref = NEXT_29NOV
        label = "next, 29 Nov"
    for target in (0.95, 0.99):
        h = point(heal, target)
        values = [v for v in ref[target] if v is not None]
        if not h or not values:
            print("%.2f: a point is missing" % target)
            continue
        hi, lo = max(values), min(values)
        print("%.2f: heal %.2f loads | highest of %s %.2f: %.1f %% of it | lowest %.2f: %.1f %% of it" % (
            target, h["loads"], label, hi, 100 * h["loads"] / hi, lo, 100 * h["loads"] / lo))

    if hfresh:
        print()
        print("-- desirable, not deciding")
        print("inserts a second: heal %.0f, HFresh %.0f (%.2f x)" % (
            heal["insertsPerSecond"], hfresh["insertsPerSecond"], heal["insertsPerSecond"] / hfresh["insertsPerSecond"]))
        h, f = phase(heal, "90-100%"), phase(hfresh, "90-100%")
        if h and f:
            print("last tenth of the ingest: heal recall %.4f with %.2f loads at ef %d; HFresh recall %.4f at searchProbe "
                  "%d (its loads are not counted)" % (h["recall"], h.get("loads") or 0, heal["queryValue"], f["recall"],
                                                      hfresh["queryValue"]))


def main(argv):
    runs_dir, names = DEFAULT_DIR, DEFAULT_RUNS
    rest = []
    i = 0
    while i < len(argv):
        if argv[i] == "--runs":
            names = argv[i + 1].split(",")
            i += 2
            continue
        rest.append(argv[i])
        i += 1
    if rest:
        runs_dir = rest[0]
    runs = [(n, r) for n, r in ((n, load(runs_dir, n)) for n in names) if r is not None]
    if not runs:
        print("no result.json under %s for %s" % (runs_dir, ", ".join(names)))
        return 1
    not_done = [n for n, r in runs if not r.get("done")]
    if not_done:
        print("NOT DONE (the run did not end): %s" % ", ".join(not_done))
    table(runs)
    criterion(runs)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
