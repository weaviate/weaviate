#!/usr/bin/env python3
"""Reads memsplit.tsv of a run with PE_MEMSPLIT (bench_memedges_memsplit_test.go):

  python3 -I -B readmemsplit.py <run dir> [callers]

1. the line of the highest footprint, split by what the Go runtime says of its
   memory at that line;
2. the growth by stretch of vectors (every million, and the first million
   apart): inserts a second, the loads of the search of an insert, the time a
   posting loaded, the search an insert, and the highest footprint and heap of
   the stretch.

The counters are those of the index since it opened; a stretch is the
difference between the first line at or past its start and the first at or
past its end. The time of the searches is summed over the callers.
"""
import sys

GB = 1e9


def main():
    run = sys.argv[1]
    callers = int(sys.argv[2]) if len(sys.argv) > 2 else 8
    rows = []
    with open(run + "/memsplit.tsv") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) != len(header):
                continue
            rows.append({k: float(v) for k, v in zip(header, parts)})
    if not rows:
        print("no lines in memsplit.tsv")
        return
    m = lambda r, name: r["/memory/classes/" + name + ":bytes"]

    print("-- the highest footprint of the ingest (memsplit.tsv, a line every 10 s, %d lines)" % len(rows))
    peak = max(rows, key=lambda r: r["footprint"])
    total, released = m(peak, "total"), m(peak, "heap/released")
    objects, live = m(peak, "heap/objects"), peak["/gc/heap/live:bytes"]
    meta = sum(m(peak, "metadata/" + k) for k in ("mspan/inuse", "mspan/free", "mcache/inuse", "mcache/free", "other"))
    parts = [
        ("heap objects, live at the last collection", min(live, objects)),
        ("heap objects since it (new, or garbage not collected yet)", max(objects - live, 0)),
        ("heap free (spans the runtime keeps, not returned)", m(peak, "heap/free")),
        ("heap unused (room in spans in use)", m(peak, "heap/unused")),
        ("stacks of goroutines", m(peak, "heap/stacks")),
        ("stacks of threads", m(peak, "os-stacks")),
        ("metadata of the runtime", meta),
        ("profiling buckets", m(peak, "profiling/buckets")),
        ("other of the runtime", m(peak, "other")),
    ]
    go = total - released
    print("  at %.0f s, %d vectors in: footprint %.2f GB (lifetime peak %.2f GB)" % (
        peak["seconds"], peak["done"], peak["footprint"] / GB, peak["lifetimePeak"] / GB))
    print("  the Go runtime holds %.2f GB (total %.2f less released %.2f); outside it %.2f GB" % (
        go / GB, total / GB, released / GB, (peak["footprint"] - go) / GB))
    for name, v in parts:
        print("    %-58s %8.2f GB %5.1f %%" % (name, v / GB, 100 * v / peak["footprint"]))
    print("  goal of the collector %.2f GB; collections so far %d" % (
        peak["/gc/heap/goal:bytes"] / GB, peak["/gc/cycles/total:gc-cycles"]))
    last = rows[-1]
    print("  the last line, %.0f s, %d vectors: footprint %.2f GB, live %.2f GB, objects %.2f GB" % (
        last["seconds"], last["done"], last["footprint"] / GB, last["/gc/heap/live:bytes"] / GB,
        m(last, "heap/objects") / GB))
    prof = [r for r in rows if r["profiled"]]
    if prof:
        print("  heap profiles written: %d, the last at %.0f s with %.2f GB of footprint (memsplit-peak.pprof)" % (
            len(prof), prof[-1]["seconds"], prof[-1]["footprint"] / GB))

    def at(n):
        for r in rows:
            if r["done"] >= n:
                return r
        return rows[-1]

    top = rows[-1]["done"]
    cuts = [(rows[0]["done"], 1e6)]
    k = 1e6
    while k < top:
        cuts.append((k, min(k + 1e6, top)))
        k += 1e6
    print()
    print("-- the growth by stretch (counters of the index; the time of the searches summed over %d callers)" % callers)
    print("  %-22s %8s %9s %10s %11s %11s %9s %8s %8s %8s %9s %9s" % (
        "vectors", "seconds", "inserts/s", "loads/ins", "us/posting", "search ms", "rounds", "search%",
        "assign%", "write%", "peak GB", "objs GB"))
    for a, b in cuts:
        ra, rb = at(a), at(b)
        ins = rb["inserted"] - ra["inserted"]
        sec = rb["seconds"] - ra["seconds"]
        if ins <= 0 or sec <= 0:
            continue
        d = lambda name: rb[name] - ra[name]
        inside = [r for r in rows if ra["seconds"] <= r["seconds"] <= rb["seconds"]]
        wall = callers * sec * 1e9
        print("  %-22s %8.0f %9.1f %10.2f %11.1f %11.2f %9.2f %8.1f %8.1f %8.1f %9.2f %9.2f" % (
            "%.2fM-%.2fM" % (ra["done"] / 1e6, rb["done"] / 1e6), sec, ins / sec, d("searchLoads") / ins,
            d("searchNs") / max(d("searchLoads"), 1) / 1e3, d("searchNs") / ins / 1e6, d("searchRounds") / ins,
            100 * d("searchNs") / wall, 100 * d("assignNs") / wall, 100 * d("writeNs") / wall,
            max(r["footprint"] for r in inside) / GB, max(m(r, "heap/objects") for r in inside) / GB))


main()
