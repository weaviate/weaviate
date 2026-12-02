# The simulation's work per vector healed on the first 300 000 arrivals
# (heal1m/diag/brief-sim.md, 2 December): TestSimTime part 4 of
# local/diag-insert, read from its JSON, as a table with the row names of the
# prototype's (heal1m/diag/agent-report-proto.md): blocks per recent,
# postings per block, recents crossed per block, code comparisons, vote
# endpoints, exact distances, store reads (count, bytes), bytes written, edges
# applied, CPU per vector.
#
# Usage: python3 -I -B sim300k.py RUN.json[.gz] [--at 300000] [--base 10000]
#                [--run NAME] [--log RUN.log]
#
#   --at    the arrivals the table is read at: the checkpoints with that many
#           arrived (a100 and settled of a run cut there), or else the nearest,
#           said so
#   --base  a checkpoint with this many arrived, when the run has one: a column
#           more, from it to each of those of --at, per vector settled in
#           between (the prototype starts from a base of 10 000 built outside
#           the clock, which it does not heal)
#   --log   the run's log: the progress lines (one a minute) around --at, with
#           the healing CPU a vector arrived, for runs with no checkpoint near it
#
# Every value is a total divided by the vectors settled (healed) at the
# checkpoint, or between the two of a difference, unless the row says per
# block. Bytes the simulation does not count are derived from counts and
# sizes and marked "≈"; the simulation reads everything from its copy in RAM
# and writes nothing to a store.
import argparse
import gzip
import json
import re
import sys

ap = argparse.ArgumentParser()
ap.add_argument("json")
ap.add_argument("--at", type=int, default=300000)
ap.add_argument("--base", type=int, default=10000)
ap.add_argument("--run")
ap.add_argument("--log")
a = ap.parse_args()


def load(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as f:
        return json.load(f)


res = load(a.json)
runs = res.get("runs") or []
if a.run:
    runs = [r for r in runs if r["run"] == a.run]
if not runs:
    sys.exit("no run%s in %s" % (" " + a.run if a.run else "", a.json))

meta = res.get("meta") or {}
dims = meta.get("dims", 0)
code_bytes = 8 * meta.get("scanCodeWords", 0)
NEIGHBORS = 16


def num(x, d=2):
    if x is None:
        return "–"
    if abs(x) >= 1000:
        return "{:,.0f}".format(x).replace(",", " ")
    return ("%." + str(d) + "f") % x


def get(cp, *path):
    x = cp
    for k in path:
        if x is None:
            return None
        x = x.get(k)
    return x


class Col:
    """A column: a checkpoint, or the difference of two."""

    def __init__(self, end, base=None):
        self.end, self.base = end, base
        self.name = end["label"] if base is None else "%s − %s" % (end["label"], base["label"])

    def settled(self):
        s = self.end["waits"]["settled"]
        return s - (self.base["waits"]["settled"] if self.base else 0)

    def v(self, *path):
        """The total of a counter over the column, None if the run lacks it."""
        e = get(self.end, *path)
        if e is None:
            return None
        if self.base is None:
            return e
        b = get(self.base, *path)
        return e - (b or 0)

    def w(self, key):
        return self.v("work", key)

    def c(self, key):
        return self.v("cost", key)


def per(x, n):
    return None if x is None or not n else x / n


def total(*xs):
    return None if any(x is None for x in xs) else sum(xs)


for run in runs:
    cfg = run.get("config") or {}
    cps = run.get("checkpoints") or []
    work_cps = [cp for cp in cps if cp.get("work")]
    if not work_cps:
        print("%s: no checkpoint with the work of the blocks" % run["run"])
        continue
    nearest = min(work_cps, key=lambda cp: abs(cp["arrived"] - a.at))
    ends = [cp for cp in work_cps if cp["arrived"] == nearest["arrived"]]
    bases = [cp for cp in work_cps if cp["arrived"] == a.base and cp["phase"] == "arrivals"]
    base = bases[0] if bases else None
    cols = []
    for end in ends:
        cols.append(Col(end))
        if base is not None and end is not base:
            cols.append(Col(end, base))

    print("## %s" % run["run"])
    print()
    print("- file: %s" % a.json)
    print("- workers W = %s, brake B = %s recent vectors (live postings %s / %s), %s vectors a second arriving, "
          "%s arriving in the run%s" % (
              cfg.get("workers"), run.get("brakeRecentVectors", "none"), res.get("livePostings"),
              cfg.get("brakeLivePostingsAVector", "–"), num(run.get("vectorsASecond"), 0), num(run.get("arriving"), 0),
              ", cut by PE_TIME_MAX_ARRIVALS" if (res.get("config") or {}).get("maxArrivals") else ""))
    if nearest["arrived"] != a.at:
        print("- **no checkpoint at %s arrived:** the nearest is %s at %s arrived" % (
            num(a.at, 0), nearest["label"], num(nearest["arrived"], 0)))
    if base is None:
        print("- no checkpoint at %s arrived: no column from it" % num(a.base, 0))
    print("- the vectors of the prototype's base (the first 10 000) are healed here as recent vectors; a column "
          "with − is from the checkpoint at %s arrived on, per vector settled in between" % num(a.base, 0))
    print()

    def row(name, f, d=2, unit=""):
        cells = []
        for col in cols:
            x = f(col)
            cells.append(num(x, d) + (unit if x is not None else ""))
        print("| %s | %s |" % (name, " | ".join(cells)))

    print("| | %s |" % " | ".join(col.name for col in cols))
    print("|---|%s" % ("---:|" * len(cols)))
    row("arrived", lambda c: c.end["arrived"] - (c.base["arrived"] if c.base else 0), 0)
    row("settled (the divisor)", lambda c: c.settled(), 0)
    row("recent left", lambda c: c.end["backlog"]["recentVectors"], 0)
    row("clock (s, healing CPU / W)", lambda c: c.end["clockSeconds"] - (c.base["clockSeconds"] if c.base else 0))
    row("wall of the run so far (s, measures included)", lambda c: c.end["seconds"] - (c.base["seconds"] if c.base else 0), 1)

    print("| **blocks per recent** | %s |" % " | ".join(num(per(c.w("blocks"), c.settled())) for c in cols))
    print("| **postings per block** | %s |" % " | ".join(num(per(c.w("postingsLoaded"), c.w("blocks"))) for c in cols))
    row("  members per block (their codes)", lambda c: per(c.w("exactVectorsRead"), c.w("blocks")), 1)
    row("  pairs of postings per block (seed + near; self apart)",
        lambda c: per(total(c.w("pairsOfTheSeedCrossed"), c.w("nearPairsCrossed")), c.w("blocks")))
    row("**recents crossed per block**", lambda c: per(c.w("recentVectorsCrossedSummedOverBlocks"), c.w("blocks")))
    row("  estimators built per vector (once a recent, kept)", lambda c: per(c.w("estimators"), c.settled()))
    row("**code comparisons** per vector", lambda c: per(total(c.w("codeDistances"), c.w("completionCodeDistances")),
                                                          c.settled()), 0)
    row("  of the blocks' crossing", lambda c: per(c.w("codeDistances"), c.settled()), 0)
    row("  of the completions", lambda c: per(c.w("completionCodeDistances"), c.settled()), 0)
    row("**vote endpoints** per vector (recounts that planned a block)", lambda c: per(total(
        c.w("voteUsedFirstHopRecentLists"), c.w("voteUsedFirstHopOldLists"), c.w("voteUsedSecondHopEntries")),
        c.settled()), 0)
    row("  first hop", lambda c: per(total(c.w("voteUsedFirstHopRecentLists"), c.w("voteUsedFirstHopOldLists")),
                                     c.settled()), 0)
    row("  second hop", lambda c: per(c.w("voteUsedSecondHopEntries"), c.settled()), 0)
    row("  every recount, those that planned nothing too (not in the clock)", lambda c: per(total(
        c.w("voteFirstHopRecentLists"), c.w("voteFirstHopOldLists"), c.w("voteSecondHopEntries")), c.settled()), 0)
    row("  recounts per vector, that planned a block", lambda c: per(c.w("voteUsedRecounts"), c.settled()))
    row("  recounts per vector, all", lambda c: per(c.w("voteRecounts"), c.settled()))
    row("**exact distances** per vector", lambda c: per(total(
        c.w("exactDistances"), c.w("codeSettleReads"), c.w("completionExactDistances")), c.settled()))
    row("  in the blocks (offers to old lists)", lambda c: per(c.w("exactDistances"), c.settled()))
    row("  at settling (the deposits read)", lambda c: per(c.w("codeSettleReads"), c.settled()))
    row("  of the completions", lambda c: per(c.w("completionExactDistances"), c.settled()))

    print("| **store reads** (RAM of the copy; count per vector, bytes per vector) | %s |" % " | ".join("" for _ in cols))
    row("  member rows: postings loaded by the blocks", lambda c: per(c.w("postingsLoaded"), c.settled()), 1)
    row("    their members' codes and ids, bytes ≈", lambda c: per(
        None if c.w("exactVectorsRead") is None else c.w("exactVectorsRead") * (code_bytes + 8), c.settled()), 0,
        " B")
    row("  member rows: postings loaded by the completions", lambda c: per(c.w("completionPostingsLoaded"), c.settled()))
    row("  old lists looked at by code (offers to old vectors)", lambda c: per(c.w("oldListsLookedAtByCode"), c.settled()))
    row("    bytes ≈ (16 entries of id and distance)", lambda c: per(
        None if c.w("oldListsLookedAtByCode") is None else c.w("oldListsLookedAtByCode") * NEIGHBORS * 8,
        c.settled()), 0, " B")
    row("  exact vectors (one an exact distance, one an estimator)", lambda c: per(total(
        c.w("exactDistances"), c.w("codeSettleReads"), c.w("completionExactDistances"), c.w("estimators")),
        c.settled()), 1)
    row("    bytes ≈ (%d B a vector)" % (4 * dims), lambda c: per(None if total(
        c.w("exactDistances"), c.w("codeSettleReads"), c.w("completionExactDistances"), c.w("estimators")) is None
        else 4 * dims * total(c.w("exactDistances"), c.w("codeSettleReads"), c.w("completionExactDistances"),
                              c.w("estimators")), c.settled()), 0, " B")
    row("  votes: first-hop old lists read (planned a block)", lambda c: per(c.w("voteUsedFirstHopOldLists"),
                                                                            c.settled()), 1)
    row("    bytes ≈ (16 ids)", lambda c: per(None if c.w("voteUsedFirstHopOldLists") is None
                                              else c.w("voteUsedFirstHopOldLists") * NEIGHBORS * 4, c.settled()), 0, " B")
    row("  votes: edges rows of their postings, no cache", lambda c: per(c.w("voteEdgesRowsNoCache"), c.settled()))
    row("  votes: the same with the cache of a seed's pass", lambda c: per(c.w("voteEdgesRowsSeedCache"), c.settled()))
    row("    of them, postings the block loads anyway", lambda c: per(c.w("voteEdgesRowsSeedCacheTheBlockLoads"),
                                                                      c.settled()))
    print("| **bytes written** | %s |" % " | ".join("0 (nothing is written)" for _ in cols))

    def deposits(c):
        e = total(c.w("entriesEntered"), c.w("entriesOfTheSamePosting"))
        old = c.w("entriesIntoOldListsByCode")
        return None if e is None or old is None else e - old

    row("**edges applied** (entries into lists) per vector", lambda c: per(total(
        c.w("entriesIntoOldListsByCode"), c.w("settleEntriesEntered"), c.w("completionEntriesEntered")), c.settled()))
    row("  into old lists in the blocks", lambda c: per(c.w("entriesIntoOldListsByCode"), c.settled()))
    row("  into the lists at settling (from the deposits)", lambda c: per(c.w("settleEntriesEntered"), c.settled()))
    row("  by the completions", lambda c: per(c.w("completionEntriesEntered"), c.settled()))
    row("  into deposits in the blocks (RAM, not lists)", lambda c: per(deposits(c), c.settled()))
    row("  in the blocks, deposits and old lists (counted always)", lambda c: per(total(
        c.w("entriesEntered"), c.w("entriesOfTheSamePosting")), c.settled()))

    row("**CPU per vector** (ms, the clock's healing CPU)", lambda c: per(None if c.c("healCpuSeconds") is None
                                                                         else 1e3 * c.c("healCpuSeconds"), c.settled()), 3)
    for key, name in (("crossCpuSeconds", "the blocks' crossing"), ("completeCpuSeconds", "the completions"),
                      ("settleReadsCpuSeconds", "the deposits read at settling"),
                      ("votesUsedCpuSeconds", "the votes, share of the recounts that planned a block"),
                      ("graphCpuSeconds", "the centroid graph (completions' nearest postings)"),
                      ("ownSearchCpuSeconds", "own searches")):
        row("  " + name, lambda c, key=key: per(None if c.c(key) is None else 1e3 * c.c(key), c.settled()), 3)
    row("  not in the clock: every vote recount", lambda c: per(None if c.c("votesAllCpuSeconds") is None
                                                                 else 1e3 * c.c("votesAllCpuSeconds"), c.settled()), 3)
    row("  not in the clock: the arrivals (provisional lists; the callers')", lambda c: per(
        None if c.c("arrivalCpuSeconds") is None else 1e3 * c.c("arrivalCpuSeconds"), c.settled()), 3)
    row("  not in the clock: planning, wall (ms)", lambda c: per(None if c.w("planSeconds") is None
                                                                  else 1e3 * c.w("planSeconds"), c.settled()), 3)
    row("  the crossing's wall (ms; W workers at once)", lambda c: per(None if c.w("crossSeconds") is None
                                                                        else 1e3 * c.w("crossSeconds"), c.settled()), 3)
    print()

    # Checks that the counters hold together, where they are counted.
    for col in cols:
        bad = []
        blocks, crossers = col.w("blocks"), col.w("recentVectorsCrossedSummedOverBlocks")
        if crossers is not None and blocks and crossers < blocks:
            bad.append("fewer recents crossed (%d) than blocks (%d)" % (crossers, blocks))
        if col.w("entriesIntoOldListsByCode") is not None and col.w("entriesIntoOldListsByCode") > (col.w("codeInverseReads") or 0):
            bad.append("more entries into old lists than exact reads for them")
        if col.w("settleEntriesEntered") is not None and col.w("settleEntriesEntered") > (col.w("codeSettleReads") or 0):
            bad.append("more entries at settling than deposits read")
        if col.w("oldListsLookedAtByCode") is not None and col.w("oldListsLookedAtByCode") < (col.w("codeInverseReads") or 0):
            bad.append("fewer old lists looked at than exact reads for them")
        if deposits(col) is not None and deposits(col) < 0:
            bad.append("negative entries into deposits")
        print("- %s: %s" % (col.name, "; ".join(bad) if bad else "the counters hold together" if crossers is not None
                             else "no counters of PE_TIME_WORK_COUNTERS in this run"))
    print()

if a.log:
    line = re.compile(r"(\d+) steps, clock ([\d.]+) s, (\d+) of (\d+) arrived, (\d+) recent in (\d+) open postings, "
                      r"([\d.]+) ms of healing CPU a vector arrived")
    points = []
    with open(a.log) as f:
        for text in f:
            m = line.search(text)
            if m:
                points.append((int(m.group(3)), float(m.group(2)), int(m.group(5)), float(m.group(7))))
    below = [p for p in points if p[0] <= a.at]
    above = [p for p in points if p[0] > a.at]
    print("### the progress lines of %s around %s arrived" % (a.log, num(a.at, 0)))
    print()
    if not points:
        print("- no progress line in the log (a run shorter than a minute)")
    for p in (below[-1:] + above[:1]):
        print("- %s arrived, clock %.1f s, %d recent: %.3f ms of healing CPU a vector arrived" % (
            num(p[0], 0), p[1], p[2], p[3]))
    if below and above:
        (x0, _, _, y0), (x1, _, _, y1) = below[-1], above[0]
        print("- linear between them at %s: %.3f ms a vector arrived (backlog ~0: about the same per vector settled)" % (
            num(a.at, 0), y0 + (y1 - y0) * (a.at - x0) / (x1 - x0)))
    print()
