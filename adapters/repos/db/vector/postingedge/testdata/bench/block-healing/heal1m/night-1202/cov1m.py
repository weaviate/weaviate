"""The quality and the edge coverage of tonight's 1M runs at their three prefixes.

    python3 -I -B cov1m.py night/<label>                  # one index, its prefixes side by side
    python3 -I -B cov1m.py night/<base> night/<proto>     # two indexes, side by side at each prefix

A run directory is one of night1m.sh (heal1m/diag/night/<label>): the final index's
result.json (the grow, its snapshots, the points as "after") and coverage.json, and a
snap<total>/ for each snapshot with its snapshot.json, result.json (the points) and
coverage.json. It prints:
  0. the run: inserts a second, CPU a vector, settled, the pauses of the snapshots
     (out of every clock) and what the healing had waiting when each was cloned;
  1. the quality at each prefix: the smallest ef at 0.95 and at 0.99, its recall and the
     loads a query there (TestHeal1MPoints over the vectors present);
  2. the edge recall (|list ∩ exact 16| / min(16, today's capacity)), mean over the
     measured vectors, by group and by tenth of arrival within the prefix;
  3. the reach (the exact 16 in the list or in the own posting, over 16);
  4. the recall against the 16 nearest of other postings;
  5. the mean entries of a list;
  6. the sizes of the groups (vectors / measured);
  7. what each index tells of itself at each prefix (splits, merges, far list, marks).
The groups of each index are its own (a split in the base is not one in the prototype);
the tenths are the same sampled vectors in both, by their place in the order of arrival.
"""

import json
import os
import sys


def load_json(path):
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f)


def run(path):
    path = path.rstrip("/")
    out = {"dir": path, "label": os.path.basename(path), "result": load_json(os.path.join(path, "result.json")),
           "prefixes": []}
    snaps = []
    for name in os.listdir(path):
        sub = os.path.join(path, name)
        if name.startswith("snap") and name[4:].isdigit() and os.path.isdir(sub):
            snaps.append((int(name[4:]), sub))
    for at, sub in sorted(snaps):
        out["prefixes"].append({"at": at, "coverage": load_json(os.path.join(sub, "coverage.json")),
                                "points": load_json(os.path.join(sub, "result.json")),
                                "snapshot": load_json(os.path.join(sub, "snapshot.json"))})
    cov = load_json(os.path.join(path, "coverage.json"))
    final = (cov or {}).get("prefix") or ((out["result"] or {}).get("vectors"))
    out["prefixes"].append({"at": final, "coverage": cov, "points": out["result"], "snapshot": None, "final": True})
    return out


def fmt_count(n):
    if n is None:
        return "?"
    if n % 1000 == 0 and n >= 10000:
        return "%dk" % (n // 1000)
    return str(n)


def columns(runs):
    """The columns: (title, run, prefix) at each prefix, the runs side by side."""
    cols = []
    ats = []
    for r in runs:
        for p in r["prefixes"]:
            if p["at"] not in ats:
                ats.append(p["at"])
    ats.sort(key=lambda a: a or 0)
    for at in ats:
        for r in runs:
            p = next((p for p in r["prefixes"] if p["at"] == at), None)
            title = fmt_count(at) if len(runs) == 1 else "%s %s" % (r["label"], fmt_count(at))
            cols.append((title, r, p))
    return cols


def group_row(p, group):
    cov = (p or {}).get("coverage")
    if not cov:
        return None
    return next((g for g in cov.get("groups", []) if g["group"] == group), None)


def table(title, cols, groups, key, count="measured", digits=4):
    print(title)
    width = max([32] + [len(g) for g in groups])
    cw = max(16, max(len(c[0]) for c in cols) + 1)
    print("| %-*s | %s |" % (width, "group", " | ".join("%-*s" % (cw, c[0]) for c in cols)))
    print("|%s|%s|" % ("-" * (width + 2), "|".join("-" * (cw + 2) for _ in cols)))
    for group in groups:
        cells = []
        for _, _, p in cols:
            row = group_row(p, group)
            if row is None:
                cell = "-"
            elif row.get(count, 0) == 0:
                cell = "n/a (%d)" % row.get("vectors", 0)
            else:
                cell = "%.*f (%d)" % (digits, row.get(key, 0.0), row.get(count, 0))
            cells.append("%-*s" % (cw, cell))
        print("| %-*s | %s |" % (width, group, " | ".join(cells)))
    print()


def quality(cols):
    print("1. The quality at each prefix (TestHeal1MPoints: the smallest ef at the target, its recall, loads a query):")
    for title, r, p in cols:
        doc = (p or {}).get("points") or {}
        after = doc.get("after")
        if not after:
            print("  %-22s no points" % title)
            continue
        parts = []
        for pt in after.get("points", []):
            if pt.get("reached"):
                parts.append("%.2f: ef %d, recall %.4f, %.2f loads, p50 %.2f ms" % (
                    pt["target"], pt["value"], pt["recall"], pt.get("loads") or 0, pt.get("p50ms") or 0))
            else:
                parts.append("%.2f: not reached" % pt.get("target", 0))
        print("  %-22s present %d | %s" % (title, after.get("present", 0), " | ".join(parts)))
    print()


def summary(runs):
    print("0. The runs:")
    for r in runs:
        d = r["result"] or {}
        print("  %s: %d vectors (base %d), %.0f inserts a second (%.1f s of inserts), settled %.1f s after the last insert"
              " (%s), %.2f ms of CPU a vector (%.2f to the last insert), %.0f B written a vector by the process, %d "
              "queries during, done %s" % (
                  r["label"], d.get("vectors", 0), d.get("base", 0), d.get("insertsPerSecond", 0),
                  d.get("insertSeconds", 0), d.get("settledAfterLastInsertSeconds", 0), d.get("settledBy", "?"),
                  d.get("cpuMsPerVector", 0), d.get("cpuMsPerVectorToLastInsert", 0),
                  d.get("processBytesWrittenPerVector", 0), d.get("duringQueries", 0), d.get("done")))
        if d.get("heal"):
            print("    heal: %s" % json.dumps(d["heal"]))
        if d.get("snapshots"):
            print("    the pauses of the snapshots, %.1f s in all, out of every clock (inserts %.1f s and settled %.1f s "
                  "with them in):" % (d.get("pausedSeconds", 0), d.get("insertWallSeconds", 0),
                                      d.get("settledWallSeconds", 0)))
            for s in d["snapshots"]:
                print("      at %d: paused %.1f s (to settle %.1f s: %d recent at the barrier, %.0f blocks; flushes and "
                      "clone %.1f s, %d flushes, cp %.2f s), CPU %.2f s (%.2f s to settle), %.1f MB written by the "
                      "process, %.1f GB free after%s" % (
                          s["at"], s["pauseSeconds"], s["drainSeconds"], s["recentAtBarrier"], s["blocksToSettle"],
                          s["flushCloneSeconds"], s["flushTries"], s["cloneSeconds"], s["cpuNs"] / 1e9,
                          s["drainCpuNs"] / 1e9, s["processBytesWritten"] / 1e6, s["freeBytesAfter"] / 1e9,
                          " | waiting at the clone: " + json.dumps(s["healAtClone"]) if s.get("healAtClone") else ""))
    print()


def facts(cols):
    print("7. What each index tells of itself:")
    for title, r, p in cols:
        cov = (p or {}).get("coverage")
        if not cov:
            print("  %-22s -" % title)
            continue
        f = cov.get("facts", {})
        keys = ("present", "splits", "merges", "livePostings", "postingsGivenOut", "farListed", "farListedNotScored",
                "recentLeft", "badlyCovered", "completed", "scoredArrivals")
        print("  %-22s %s" % (title, ", ".join("%s %s" % (k, json.dumps(f[k])) for k in keys if k in f)))
    print()


def main():
    if len(sys.argv) not in (2, 3):
        print(__doc__)
        return 1
    runs = [run(p) for p in sys.argv[1:]]
    cols = columns(runs)
    truths = {}
    for _, r, p in cols:
        cov = (p or {}).get("coverage")
        if cov:
            truths.setdefault(cov["prefix"], set()).add(os.path.basename(cov["truth"]))
    for prefix, names in sorted(truths.items()):
        if len(names) > 1:
            print("WARNING: the prefix %d is scored with different truths: %s" % (prefix, sorted(names)))
    summary(runs)
    quality(cols)
    groups = []
    for _, _, p in cols:
        for g in ((p or {}).get("coverage") or {}).get("groups", []):
            if g["group"] not in groups:
                groups.append(g["group"])
    if not groups:
        print("no coverage")
        return 0
    table("2. Edge recall, mean (measured):", cols, groups, "recall")
    table("3. Reach: the exact 16 in the list or in the own posting, over 16, mean (measured):", cols, groups, "reach")
    table("4. Recall against the 16 nearest of other postings, mean (measured):", cols, groups, "recallOtherPostings",
          "otherMeasured")
    table("5. Mean entries of a list (vectors in the index):", cols, groups, "meanEdges", "vectors", 2)
    print("6. Group sizes (vectors / measured / with no edge / capacity 0 / absent):")
    width = max(len(g) for g in groups)
    for group in groups:
        parts = []
        for title, _, p in cols:
            row = group_row(p, group)
            parts.append("%s %s" % (title, "-" if row is None else "%d/%d/%d/%d/%d" % (
                row["vectors"], row["measured"], row["noEdge"], row["skipped"], row.get("absent", 0))))
        print("  %-*s %s" % (width, group, "; ".join(parts)))
    print()
    facts(cols)
    print("Not comparable: the pauses of the snapshots (each index waited, with its callers at the barrier and its "
          "queries paused, until no recent vector was left, then flushed and cloned) are out of every clock and of "
          "the CPU a vector, not of the bytes a vector (what a pause writes is mostly writeback the clone forces "
          "early); the snapshots of a healing index are taken with no recent vector left but with whatever else "
          "it had waiting (open postings, completions: 'waiting at the clone'), which the final index had Settle "
          "finish before its points and coverage; the round that reaches a snapshot ends at it, with fewer callers.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
