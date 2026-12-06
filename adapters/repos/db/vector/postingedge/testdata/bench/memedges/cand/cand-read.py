"""The arms of a session of the two experiments on the search of an insert,
side by side: python3 -I -B exp-read.py <run dir> [<run dir> ...]

Reads of every run dir its result.json (TestHeal1MGrow with the switches of
bench_exp_test.go), memsplit.tsv (its last line less its first: what the process
allocated over the ingest, the collections, the CPU of the collector) and rusage.txt, and
prints one line an arm of:

  - the load: inserts a second, CPU a vector, what the process wrote, the
    highest footprint of the ingest;
  - the search of an insert: loads an insert, us a posting (the clock of the
    searches over the postings loaded), ms an insert;
  - a) what the process allocates a vector (bytes and objects), collections,
    CPU of the collector and of the assists a vector;
  - settled: the heap, and the points (0.95, 0.99, ef 160) with their loads,
    QPS and recall; and the points with no limit of sources in the queries
    where the arm has them (inproc.allSources);
  - b) the counts by loaded posting of the plans of PE_PLAN_COUNTS;
  - the clocks of the batches where the arm has them (extra.batchClocks).
"""
import json
import os
import sys


def memsplit_ends(run):
    """The first and the last line of memsplit.tsv: the harness writes one when
    the timed inserts start and one when the ingest is settled."""
    path = os.path.join(run, "memsplit.tsv")
    if not os.path.exists(path):
        return None, None
    rows = []
    with open(path) as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) == len(header):
                rows.append({k: float(v) for k, v in zip(header, parts)})
    if len(rows) < 2:
        return None, None
    return rows[0], rows[-1]


def points(block):
    out = []
    for p in (block or {}).get("points", []):
        out.append("ef %d: recall %.4f, %.2f loads, %.0f qps" % (p["value"], p["recall"], p["loads"], p["qps"]))
    return " | ".join(out)


def main():
    for run in sys.argv[1:]:
        r = json.load(open(os.path.join(run, "result.json")))
        n = r["timedVectors"]
        m = r["marks"]
        ic = r["indexCounters"]
        extra = r.get("extra", {})
        inproc = r.get("inproc", {})
        ingest = [p for p in r.get("phases", {}).get("phases", []) if p["name"] == "ingest"]
        written = m["lastInsert"]["processBytesWritten"] - m["start"]["processBytesWritten"]
        print("== %s: captureChosen %s, insertSources %s (negative: none), querySources %s" % (
            os.path.basename(run.rstrip("/")), extra.get("captureChosen"), extra.get("insertSources"),
            extra.get("querySources")))
        print("   load: %.1f inserts/s over %.1f s, CPU %.3f ms a vector, written %.2f GB (%.0f B a vector), footprint of the ingest %.2f GB"
              % (r["insertsPerSecond"], r["insertSeconds"], r["cpuMsPerVector"], written / 1e9, written / n,
                 (ingest[0]["peakFootprint"] if ingest else 0) / 1e9))
        loads = max(ic["searchLoads"], 1)
        print("   search of an insert: %.2f loads, %.1f us a posting, %.2f ms an insert, %.2f rounds; of the callers' clock %.1f %%"
              % (loads / ic["inserted"], ic["searchNs"] / loads / 1e3, ic["searchNs"] / ic["inserted"] / 1e6,
                 ic["searchRounds"] / ic["inserted"], 100 * ic["searchNs"] / (r["callers"] * r["insertSeconds"] * 1e9)))
        first, last = memsplit_ends(run)
        if last:
            def over(name):
                return last.get(name, 0) - first.get(name, 0)
            ab, ao = over("/gc/heap/allocs:bytes"), over("/gc/heap/allocs:objects")
            gc, assist = over("/cpu/classes/gc/total:cpu-seconds"), over("/cpu/classes/gc/mark/assist:cpu-seconds")
            vectors = max(over("done"), 1)
            print("   allocated from %.1f s to %.1f s (%d vectors): %.2f GB, %.0f B and %.1f objects a vector; %d collections; "
                  "CPU of the collector %.1f s (%.3f ms a vector), of it assists %.1f s (%.3f ms a vector)"
                  % (first["seconds"], last["seconds"], vectors, ab / 1e9, ab / vectors, ao / vectors,
                     over("/gc/cycles/total:gc-cycles"), gc, 1e3 * gc / vectors, assist, 1e3 * assist / vectors))
        settled = inproc.get("settled", {})
        heap = settled.get("heap", {})
        if heap:
            print("   settled: heap %.1f MB, %d collections since the start" % (heap["heapAlloc"] / 1e6, heap.get("numGC", 0)))
        print("   points: " + points(settled.get("points")))
        if inproc.get("querySources"):
            print("   points, with the limit of PE_POINTS_QUERY_SOURCES in the queries: " + points(inproc["querySources"]))
        pc = inproc.get("planCounts")
        if pc:
            print("   %d plans, limit %d: %.2f loads a plan; a loaded posting: %.1f members, %.1f sources, %.1f edges followed, "
                  "%.1f to a loaded posting, %.1f seen before, %.1f new"
                  % (pc["plans"], pc["sourceLimit"], pc["loadsAPlan"], pc["membersAPosting"], pc["sourcesAPosting"],
                     pc["edgesFollowedAPosting"], pc["endpointsInLoadedAPosting"], pc["endpointsRepeatedAPosting"],
                     pc["endpointsScoredAPosting"]))
        if extra.get("batchClocks"):
            print("   batch clocks: " + json.dumps(extra["batchClocks"]))


main()
