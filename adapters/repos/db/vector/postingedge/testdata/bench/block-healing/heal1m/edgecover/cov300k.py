"""The edge coverage at 300 000 of today's base, the prototype and the simulation, one table.

    python3 -I -B cov300k.py --base q300k/<label> --heal q300k/<label> --sim simcov/<label>

Each argument is a directory of results (or a coverage.json in it): quality300k.sh's
heal1m/diag/q300k/<label>/ (coverage.json and result.json) and simcov300k.sh's
heal1m/diag/simcov/<label>/ (coverage.json and sim.json). Any of the three may be
left out; its column then shows a dash.

It prints:
  1. the table the brief asks for: one row a group (all, last 10 %, split after
     arrival, completed, far, and the others the scoring has), its size and the
     edge recall in each index; the groups are of each index's own (the vectors a
     split moved in the base are not those it moved in the prototype);
  2. the same with the recall against the 16 nearest of other postings, the reach
     (an own-posting neighbour counted as found) and the mean entries of a list;
  3. the same vectors in the three: groups taken from one index and scored in all;
  4. the quality after settled: the smallest ef at 0.95 and at 0.99 and the loads
     there (TestHeal1MPoints for the two real indexes, the curve of the settled
     checkpoint for the simulation);
  5. what each index tells of itself (splits, merges, far list, marks, checks).
"""

import argparse
import json
import os
import sys

COLUMNS = (("base", "base"), ("heal", "prototype"), ("sim", "simulation"))
TABLE_GROUPS = ("all", "last 10 %", "split after arrival", "completed", "far")

# The flags of bench_heal1m_covscore_test.go, in its order.
FLAG_NAMES = (
    "sampled", "farCandidate", "farInSim", "last10", "pastBase", "split", "moved", "merged", "noArrival", "bad",
    "completed", "far", "absent", "otherShort",
)
FLAG = {name: 1 << i for i, name in enumerate(FLAG_NAMES)}


def load(path):
    if path is None:
        return None, None
    cov = path if path.endswith(".json") else os.path.join(path, "coverage.json")
    directory = os.path.dirname(cov)
    with open(cov) as f:
        doc = json.load(f)
    extra = None
    for name in ("result.json", "sim.json"):
        candidate = os.path.join(directory, name)
        if os.path.exists(candidate):
            with open(candidate) as f:
                extra = (name, json.load(f))
            break
    return doc, extra


def cell(row, key="recall", count="measured"):
    if row is None:
        return "-"
    if row.get(count, 0) == 0:
        return "n/a (%d)" % row.get("vectors", 0)
    return "%.4f (%d)" % (row.get(key, 0.0), row.get(count, 0))


def table(title, docs, groups, key, count="measured", note=""):
    print(title)
    if note:
        print(note)
    width = 32
    print("| %-*s | %s |" % (width, "group", " | ".join("%-17s" % name for _, name in COLUMNS)))
    print("|%s|%s|" % ("-" * (width + 2), "|".join("-" * 19 for _ in COLUMNS)))
    for group in groups:
        cells = []
        for which, _ in COLUMNS:
            doc = docs.get(which)
            row = None
            if doc is not None:
                row = next((r for r in doc["groups"] if r["group"] == group), None)
            cells.append("%-17s" % cell(row, key, count))
        print("| %-*s | %s |" % (width, group, " | ".join(cells)))
    print()


def sizes(docs, groups):
    print("Group sizes (vectors in the group / measured / with no edge / capacity 0 left out / absent):")
    for group in groups:
        parts = []
        for which, name in COLUMNS:
            doc = docs.get(which)
            row = None if doc is None else next((r for r in doc["groups"] if r["group"] == group), None)
            if row is None:
                parts.append("%s -" % name)
            else:
                parts.append("%s %d/%d/%d/%d/%d" % (name, row["vectors"], row["measured"], row["noEdge"], row["skipped"],
                                                    row.get("absent", 0)))
        print("  %-30s %s" % (group, "; ".join(parts)))
    print()


def same_vectors(docs):
    """Groups taken from one index's flags, scored in every index by row."""
    by_row = {}
    for which, _ in COLUMNS:
        doc = docs.get(which)
        if doc is None:
            continue
        v = doc["vectors"]
        by_row[which] = {row: (v["recall"][i], v["recallOtherPostings"][i], v["reach"][i], v["flags"][i])
                         for i, row in enumerate(v["row"])}
    if len(by_row) < 2:
        return
    rules = (
        ("split after arrival in the prototype", "heal", lambda f: f & FLAG["sampled"] and f & FLAG["split"]),
        ("in its arrival posting in the prototype", "heal",
         lambda f: f & FLAG["sampled"] and not f & (FLAG["split"] | FLAG["moved"] | FLAG["merged"] | FLAG["noArrival"])),
        ("completed in the prototype", "heal", lambda f: f & FLAG["sampled"] and f & FLAG["bad"] and f & FLAG["completed"]),
        ("found badly covered, not completed, in the prototype", "heal",
         lambda f: f & FLAG["sampled"] and f & FLAG["bad"] and not f & FLAG["completed"]),
        ("split after arrival in the base", "base", lambda f: f & FLAG["sampled"] and f & FLAG["split"]),
        ("completed in the simulation", "sim", lambda f: f & FLAG["sampled"] and f & FLAG["completed"]),
        ("far in the base", "base", lambda f: f & (FLAG["sampled"] | FLAG["farCandidate"]) and f & FLAG["far"]),
        ("far in the prototype", "heal", lambda f: f & (FLAG["sampled"] | FLAG["farCandidate"]) and f & FLAG["far"]),
        ("far in the simulation", "sim", lambda f: f & (FLAG["sampled"] | FLAG["farCandidate"]) and f & FLAG["far"]),
    )
    print("3. The same vectors in the three: the group of one index, scored by row in each (edge recall, measured):")
    width = 52
    print("| %-*s | %s |" % (width, "group (taken from)", " | ".join("%-17s" % name for _, name in COLUMNS)))
    print("|%s|%s|" % ("-" * (width + 2), "|".join("-" * 19 for _ in COLUMNS)))
    for name, source, rule in rules:
        if source not in by_row:
            continue
        rows = [row for row, value in by_row[source].items() if rule(value[3])]
        cells = []
        for which, _ in COLUMNS:
            if which not in by_row:
                cells.append("%-17s" % "-")
                continue
            values = [by_row[which][row][0] for row in rows if row in by_row[which] and by_row[which][row][0] >= 0]
            cells.append("%-17s" % ("%.4f (%d)" % (sum(values) / len(values), len(values)) if values else "n/a (0)"))
        print("| %-*s | %s |" % (width, "%s [%d]" % (name, len(rows)), " | ".join(cells)))
    print()


def quality(docs, extras):
    print("4. The quality after settled (smallest ef at the target, its recall, loads a query):")
    for which, name in COLUMNS:
        extra = extras.get(which)
        if extra is None:
            print("  %-11s -" % name)
            continue
        kind, doc = extra
        parts = []
        if kind == "result.json":
            after = doc.get("after")
            if not after:
                print("  %-11s no points in result.json" % name)
                continue
            for p in after.get("points", []):
                if p.get("reached"):
                    parts.append("%.2f: ef %d, recall %.4f, %.2f loads" % (p["target"], p["value"], p["recall"], p["loads"]))
                else:
                    parts.append("%.2f: not reached" % p.get("target", 0))
            parts.append("present %d, basis: %s" % (after.get("present", 0), after.get("recallBasis", "?")))
        else:
            runs = doc.get("runs") or []
            cps = runs[0].get("checkpoints", []) if runs else []
            settled = next((cp for cp in reversed(cps) if cp.get("phase") == "settled"), None)
            if settled is None:
                print("  %-11s no settled checkpoint in sim.json" % name)
                continue
            search = settled.get("search", {})
            for p in search.get("points", []):
                parts.append("%.2f: ef %d, recall %.4f, %.2f loads" % (p["target"], p["ef"], p["recall"], p["loads"]))
            for target in search.get("missed", []):
                parts.append("%.2f: not reached on its grid" % target)
            parts.append("present %d, the simulation's own curve (its grid, interpolated) over today's 1M layout of "
                         "4 107 postings: its ef and loads are not those of the two real indexes" %
                         settled.get("present", 0))
        print("  %-11s %s" % (name, " | ".join(parts)))
    print()


def facts(docs):
    print("5. What each index tells of itself:")
    for which, name in COLUMNS:
        doc = docs.get(which)
        if doc is None:
            continue
        f = doc.get("facts", {})
        keys = sorted(k for k in f if k not in ("heal",))
        print("  %-11s %s" % (name, ", ".join("%s %s" % (k, json.dumps(f[k])) for k in keys)))
    print()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base")
    parser.add_argument("--heal")
    parser.add_argument("--sim")
    args = parser.parse_args()
    docs, extras = {}, {}
    for which, _ in COLUMNS:
        doc, extra = load(getattr(args, which))
        if doc is not None:
            docs[which], extras[which] = doc, extra
    if not docs:
        parser.error("no results given")
    first = next(iter(docs.values()))
    for which, doc in docs.items():
        for key in ("truth", "prefix", "sampled", "scored", "k", "seed"):
            if doc.get(key) != first.get(key) and key != "truth":
                print("WARNING: %s has %s %s, the first one %s: not the same truth" % (which, key, doc.get(key),
                                                                                         first.get(key)))
        if os.path.basename(doc["truth"]) != os.path.basename(first["truth"]):
            print("WARNING: %s was scored with %s, the first one with %s" % (which, doc["truth"], first["truth"]))
    print("The edge coverage at %d: %d sampled vectors (seed %d) and %d far candidates, the exact %d among the %d "
          "present, truth %s" % (first["prefix"], first["sampled"], first["seed"], first["scored"] - first["sampled"],
                                 first["nearest"], first["prefix"], first["truth"]))
    print()
    groups = [g["group"] for g in first["groups"]]
    rest = [g for g in groups if g not in TABLE_GROUPS]
    table("1. Edge recall (simTimeEdge's metric: |list ∩ exact 16| / min(16, today's capacity)), mean (measured):",
          docs, TABLE_GROUPS, "recall")
    sizes(docs, TABLE_GROUPS)
    table("   The other groups of the scoring:", docs, rest, "recall")
    table("2a. Recall against the 16 nearest of other postings (those a list can hold), mean (measured):", docs,
          groups, "recallOtherPostings", "otherMeasured")
    table("2b. Reach (mine): the exact 16 in the list or in the own posting, over 16, mean (measured):", docs, groups,
          "reach")
    table("2c. Mean entries of a list (vectors in the index):", docs, groups, "meanEdges", "vectors")
    same_vectors(docs)
    quality(docs, extras)
    facts(docs)
    print("Not comparable: the simulation has today's 1M layout from arrival 0 (4 107 postings, no split, no move), "
          "so its 'split after arrival' and 'moved' are empty; it heals the first 10 000, which the harness builds as "
          "its base outside the clock ('past the base' leaves them out); its far group is the rule of far.go over its "
          "layout at the prefix, the real ones are each index's own list; the base has no completion.")


if __name__ == "__main__":
    sys.exit(main())
