# The gate of the incremental improvement by blocks of postings, as
# pre-registered in bench-report.md ("Mejora incremental por bloques de
# postings: simulación, y su puerta", 2026-11-29, with the user's two
# amendments of the same evening), written before any of its data existed:
#   quality: the loads at 0.95 no more than 5 % over those of the index of
#            today, and at 0.99 no more than 10 %, measured in the same
#            invocation; the first K at which both hold;
#   CPU:     that of the crossings up to that K, user and system, plus the
#            arrival, a vector connected: a third of an insert of today or
#            less;
#   loads:   the postings loaded a vector connected up to that K: a fifth of
#            those of an insert of today or less;
#   decides: the recent vectors against all (mode rec), with the 5 % and with
#            the 10 %: one same configuration (blocks, variant, kernel) has to
#            hold for both. All against all with recent vectors is a
#            reference; from scratch goes aside.
# With --slack X every threshold is X times as wide (the quality, 5X and 10X
# per cent): "within X times of the thresholds". With --decide-file the
# answer goes to a file: a first line yes, no or undecided, and the reasons.
# Usage: python3 -I -B sim6.py --runs b.json c.json ... [--kernel a.json]
#   --arrival-ms 0.69 --cpu-third 3.13 [--cpu-third-alt 2.57]
#   --loads-fifth 12.4 [--slack 1.5] [--decide-file decide.txt]
import argparse, json, os

ap = argparse.ArgumentParser()
ap.add_argument("--runs", nargs="*", default=[])
ap.add_argument("--kernel")
ap.add_argument("--arrival-ms", type=float, default=0.0)
ap.add_argument("--cpu-third", type=float)
ap.add_argument("--cpu-third-alt", type=float)
ap.add_argument("--loads-fifth", type=float)
ap.add_argument("--slack", type=float, default=1.0)
ap.add_argument("--decide-file")
a = ap.parse_args()

STAGES = (16, 32, 64, 128, 256)
RANKS = ("1-16", "17-32", "33-64", "65-128", "129-256", "beyond")
CLASSES = ("seed", "near", "far")


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        print("no data in %s (%s)" % (path, e))
        return None


def point(curve, target):
    for p in (curve or {}).get("points") or []:
        if abs(p.get("target", 0) - target) < 1e-9:
            return p
    return None


def grid(curve, ef):
    for p in (curve or {}).get("grid") or []:
        if p.get("ef") == ef:
            return p
    return None


def over(p, ref):
    return 100 * (p["loads"] / ref["loads"] - 1) if p and ref and ref["loads"] else float("nan")


def loads(p, ref):
    if not p:
        return "%-26s" % "not reached"
    return "ef %4d %7.2f (%+6.1f %%)" % (p["ef"], p["loads"], over(p, ref))


def quality(cp, today, x=1.0):
    """The quality of the gate at a checkpoint, the thresholds x times as wide."""
    for target, limit in ((0.95, 0.05), (0.99, 0.10)):
        p, ref = point(cp["search"], target), point(today, target)
        if not p or not ref or p["loads"] > ref["loads"] * (1 + limit * x):
            return False
    return True


def cost(cp, n):
    """CPU of the crossings in ms and postings loaded, a vector connected."""
    cpu = 1e3 * (cp.get("crossCpuUserSeconds", 0) + cp.get("crossCpuSystemSeconds", 0)) / n
    return cpu, cp["cost"]["postingsLoaded"] / n


def stage_name(cp):
    if cp.get("partial"):
        return "%d*" % cp["stage"]
    return "%d" % cp["stage"]


def describe(cfg):
    start = "from scratch" if cfg["start"] == "z" else "the %g %% most recent" % (100 * cfg.get("recentShare", 0))
    mode = "all against all" if cfg["mode"] == "all" else "the recent against all"
    variant = "the whole block" if cfg["variant"] == "whole" else "only the near pairs"
    kernel = "the kernel of today" if cfg["kernel"] == "hoy" else "code against code"
    return "%s | %s | %s | %s, %d kept | blocks of %d | up to K = %d" % (
        start, mode, variant, kernel, cfg["keptByCodeAVector"], cfg["postingsABlock"], cfg["lastStage"])


def ended(run):
    cut = run.get("cut")
    if run.get("unfinished"):
        return "UNFINISHED: the invocation ended before the run did (%d checkpoints)" % len(run.get("checkpoints") or [])
    if not cut:
        return "complete"
    cps = run.get("checkpoints") or []
    where = "after stage %d" % cut["stage"] if cut["stage"] else "before its first stage"
    if cut.get("partial"):
        where = "inside stage %d" % cut["stage"]
        if cps and cps[-1].get("pairsOfTheStage"):
            where += " (%d of its %d pairs crossed)" % (cps[-1]["pairsOfTheStageCrossed"], cps[-1]["pairsOfTheStage"])
    return "CUT, %s, %s, checkpoint %d, with %.3f ms of CPU with the arrival and %.2f postings loaded a vector" % (
        cut["reason"], where, cut["checkpoint"], cut["cpuMsAVectorWithArrival"], cut["postingsLoadedAVector"])


def how(run):
    """How a run ended, in two words."""
    if run.get("unfinished"):
        return "unfinished"
    if run.get("cut"):
        return "cut, %s" % run["cut"]["reason"]
    return "complete"


def passing(run, today, x):
    """The first checkpoint of a run where the quality, the CPU with the
    arrival and the loads hold, the thresholds x times as wide."""
    n = run["vectorsToConnect"]
    for cp in run.get("checkpoints") or []:
        cpu, per = cost(cp, n)
        if not quality(cp, today, x):
            continue
        if a.cpu_third is not None and cpu + a.arrival_ms > a.cpu_third * x:
            continue
        if a.loads_fifth is not None and per > a.loads_fifth * x:
            continue
        return cp
    return None


def state(run, today, cp):
    n = run["vectorsToConnect"]
    cpu, per = cost(cp, n)
    return "K = %s: 0.95 %+.1f %%, 0.99 %+.1f %%, %.3f ms of CPU with the arrival, %.2f postings loaded a vector" % (
        stage_name(cp), over(point(cp["search"], 0.95), point(today, 0.95)),
        over(point(cp["search"], 0.99), point(today, 0.99)), cpu + a.arrival_ms, per)


def open_ended(run):
    """A run that says nothing final when it does not pass: it did not end,
    or the deadline cut it."""
    return bool(run.get("unfinished")) or (run.get("cut") or {}).get("reason") == "deadline"


entries = []  # (file, run, today's curve)
for path in a.runs:
    res = load(path)
    if not res:
        continue
    name = os.path.basename(path)
    today = (res.get("today") or {}).get("search")
    t95, t99 = point(today, 0.95), point(today, 0.99)
    lim = res.get("limits") or {}
    print("%s: %s | %d live postings, %s vectors, %d queries | today: 0.95 %s | 0.99 %s" % (
        name, res.get("dir"), res.get("livePostings", 0), res.get("vectors"), res.get("queries", 0),
        "ef %d, %.2f loads" % (t95["ef"], t95["loads"]) if t95 else "not reached",
        "ef %d, %.2f loads" % (t99["ef"], t99["loads"]) if t99 else "not reached"))
    print("  the early stops of the invocation: CPU %s ms and %s postings loaded a vector, %s ms of arrival, slack %s%s%s" % (
        lim.get("cpuMsAVector", 0) or "no", lim.get("postingsLoadedAVector", 0) or "no", lim.get("arrivalMs", 0),
        lim.get("slack", 1), ", deadline %d" % lim["deadlineUnix"] if lim.get("deadlineUnix") else "",
        " | LOOSE BLOCKS: a seed takes the postings free in its round" if lim.get("looseBlocks") else ""))
    if res.get("notStarted"):
        print("  NOT STARTED, past the deadline: %s" % ", ".join(res["notStarted"]))
    for run in res.get("runs") or []:
        entries.append((name, run, today))

if a.cpu_third is None or a.loads_fifth is None:
    print("no --cpu-third or no --loads-fifth: the gate is read on the quality alone")

for name, run, today in entries:
    cfg, n = run["config"], run["vectorsToConnect"]
    cps = run.get("checkpoints") or []
    print("\n== %s (%s)%s" % (run["spec"], name, "  [REFERENCE, no part of the gate, never stopped early]" if cfg.get("reference") else ""))
    print("  %s | %d vectors to connect" % (describe(cfg), n))
    print("  %s" % ended(run))
    print("  the curve (K* is a run cut inside the stage; against today in brackets):")
    print("      K  0.95                      0.99                      ef 20: recall  loads  ef 160: recall  loads  quality        edges  no edge")
    first = None
    for cp in cps:
        inside = quality(cp, today)
        if inside and first is None:
            first = cp
        g20, g160 = grid(cp["search"], 20) or {}, grid(cp["search"], 160) or {}
        print("  %5s  %s %s        %.4f %6.2f          %.4f %6.2f  %-7s %12d %8d" % (
            stage_name(cp), loads(point(cp["search"], 0.95), point(today, 0.95)),
            loads(point(cp["search"], 0.99), point(today, 0.99)), g20.get("recall", float("nan")),
            g20.get("loads", float("nan")), g160.get("recall", float("nan")), g160.get("loads", float("nan")),
            "inside" if inside else "outside", cp.get("edges", 0), cp.get("vectorsWithNoEdge", 0)))
    t20, t160 = grid(today, 20) or {}, grid(today, 160) or {}
    print("  today                                                           %.4f %6.2f          %.4f %6.2f" % (
        t20.get("recall", float("nan")), t20.get("loads", float("nan")), t160.get("recall", float("nan")),
        t160.get("loads", float("nan"))))
    print("  the first K with the loads within +5 %% at 0.95 and +10 %% at 0.99 of today: %s" % (
        "K = %s" % stage_name(first) if first else "none"))
    print("  the cost a vector to connect, since the start of the run:")
    print("      K     by code  (symmetric)    exact  postings  vectors read    (used)  blocks/1000  postings/block  CPU ms: user  system     all  +arrival   wall s")
    for cp in cps:
        c = cp["cost"]
        cpu, per = cost(cp, n)
        print("  %5s  %10.0f  %11.0f  %7.0f  %8.3f  %12.1f  %8.1f  %11.3f  %14.2f  %12.3f  %6.3f  %6.3f  %8.3f  %7.0f" % (
            stage_name(cp), c["codeDistances"] / n, c["codePairsOfASymmetricKernel"] / n, c["exactDistances"] / n, per,
            c["exactVectorsRead"] / n, c["exactVectorsUsed"] / n, 1e3 * c["blocks"] / n,
            c["postingsLoaded"] / max(c["blocks"], 1), 1e3 * cp.get("crossCpuUserSeconds", 0) / n,
            1e3 * cp.get("crossCpuSystemSeconds", 0) / n, cpu, cpu + a.arrival_ms, cp.get("seconds", 0)))
    if first is not None:
        cpu, per = cost(first, n)
        line = "  the gate at K = %s: quality inside" % stage_name(first)
        ok = True
        if a.cpu_third is not None:
            fits = cpu + a.arrival_ms <= a.cpu_third
            ok = ok and fits
            line += " | CPU %.3f ms with the arrival against %.2f, a third: %s" % (
                cpu + a.arrival_ms, a.cpu_third, "inside" if fits else "OUT")
            if a.cpu_third_alt is not None:
                line += " (against %.2f: %s)" % (
                    a.cpu_third_alt, "inside" if cpu + a.arrival_ms <= a.cpu_third_alt else "OUT")
        if a.loads_fifth is not None:
            fits = per <= a.loads_fifth
            ok = ok and fits
            line += " | %.2f postings loaded against %.1f, a fifth: %s" % (per, a.loads_fifth, "inside" if fits else "OUT")
        print(line + " => %s" % ("inside" if ok else "OUT"))
    else:
        print("  the gate: the quality is never inside => OUT")


def decide(x):
    """The gate with every threshold x times as wide: by configuration of the
    recent against all, with the 5 % and the 10 %."""
    configs = {}
    for name, run, today in entries:
        cfg = run["config"]
        if cfg["mode"] != "rec" or cfg["start"] == "z":
            continue
        key = (cfg["postingsABlock"], cfg["variant"], cfg["kernel"], cfg["keptByCodeAVector"])
        configs.setdefault(key, []).append((name, run, today))
    lines, answers = [], []
    for key in sorted(configs):
        g, variant, kernel, kept = key
        title = "blocks of %d, %s, %s, %d kept" % (
            g, "the whole block" if variant == "whole" else "only the near pairs",
            "the kernel of today" if kernel == "hoy" else "code against code", kept)
        verdicts = []
        for share in (0.05, 0.10):
            runs = [e for e in configs[key] if abs(e[1]["config"].get("recentShare", 0) - share) < 1e-9]
            found = []
            for name, run, today in runs:
                cp = passing(run, today, x)
                if cp is not None:
                    found.append(("yes", "holds at %s" % state(run, today, cp)))
                    continue
                cps = run.get("checkpoints") or []
                last = "its last point, %s" % state(run, today, cps[-1]) if cps else "no point measured"
                if open_ended(run):
                    found.append(("open", "does not hold where it got to, and it did not end (%s): %s" % (how(run), last)))
                else:
                    found.append(("no", "does not hold at any point (%s): %s" % (how(run), last)))
            # One that holds decides; then one that did not end leaves it open.
            verdict, detail = "open", "no run"
            for want in ("yes", "open", "no"):
                hits = [f for f in found if f[0] == want]
                if hits:
                    verdict, detail = hits[0]
                    break
            verdicts.append(verdict)
            lines.append("  %s, the %g %% most recent: %s" % (title, 100 * share, detail))
        answer = "yes" if verdicts == ["yes", "yes"] else "no" if "no" in verdicts else "open"
        answers.append(answer)
        lines.append("  => %s: %s" % (title, {"yes": "HOLDS with both", "no": "does not hold", "open": "not decided"}[answer]))
    if "yes" in answers:
        return "yes", lines
    if not answers or "open" in answers:
        return "undecided", lines or ["  no run of the recent vectors against all"]
    return "no", lines


print("\n==== THE GATE AT THIS SIZE: the recent vectors against all, with the 5 % and with the 10 %, one same configuration")
print("     (quality +5 %% at 0.95 and +10 %% at 0.99 of today, CPU with the arrival %s ms or less, %s postings loaded or fewer)" % (
    a.cpu_third, a.loads_fifth))
answer, lines = decide(1.0)
print("\n".join(lines))
print("  THE GATE %s" % {"yes": "PASSES at this size", "no": "DOES NOT PASS at this size",
                         "undecided": "IS NOT DECIDED at this size: runs are missing or did not end"}[answer])

refs = [e for e in entries if e[1]["config"].get("reference")]
if refs:
    print("\n  the reference, all against all with recent vectors (no part of the gate):")
    for name, run, today in refs:
        cp = passing(run, today, 1.0)
        cps = run.get("checkpoints") or []
        print("    %s: %s | %s" % (run["spec"], "would hold at %s" % state(run, today, cp) if cp is not None else
                                   "holds at no point; its last, %s" % state(run, today, cps[-1]) if cps else "no point measured",
                                   how(run)))
aside = [e for e in entries if e[1]["config"]["start"] == "z"]
if aside:
    print("\n  aside, from scratch, with the same thresholds (it does not decide):")
    for name, run, today in aside:
        cp = passing(run, today, 1.0)
        cps = run.get("checkpoints") or []
        print("    %s: %s | %s" % (run["spec"], "holds at %s" % state(run, today, cp) if cp is not None else
                                   "holds at no point; its last, %s" % state(run, today, cps[-1]) if cps else "no point measured",
                                   how(run)))

if a.slack != 1.0 or a.decide_file:
    answer, lines = decide(a.slack)
    print("\n==== WITHIN %g TIMES OF THE THRESHOLDS (quality +%g %% and +%g %%, CPU %s ms, %s postings loaded): %s" % (
        a.slack, 5 * a.slack, 10 * a.slack, a.cpu_third * a.slack if a.cpu_third is not None else None,
        a.loads_fifth * a.slack if a.loads_fifth is not None else None, answer.upper()))
    print("\n".join(lines))
    if a.decide_file:
        with open(a.decide_file, "w") as f:
            f.write(answer + "\n")
            f.write("within %g times of the thresholds, the recent vectors against all with the 5 %% and the 10 %%\n" % a.slack)
            f.write("\n".join(line.strip() for line in lines) + "\n")
        print("  written to %s" % a.decide_file)

print("\n==== THE PAIRS OF POSTINGS CROSSED: the share of the crossings that put some edge into a list, and the edges put per")
print("     100 vectors of the pair, by stage and by neighbor rank (the least of the two ranks), n the crossings")
for name, run, today in entries:
    cps = run.get("checkpoints") or []
    rows = {}
    for cp in cps:
        for r in cp.get("pairsByRank") or []:
            rows[(r["class"], cp["stage"], r["ranks"])] = r
    if not rows:
        continue
    print("\n  %s (%s), blocks of %d%s" % (run["spec"], name, run["config"]["postingsABlock"],
                                        "" if not run.get("cut") and not run.get("unfinished") else "  [it did not reach its last stage]"))
    for cls in CLASSES:
        stages = sorted({k[1] for k in rows if k[0] == cls})
        if not stages:
            continue
        print("    %-4s  stage  %s" % (cls, "  ".join("%25s" % r for r in RANKS)))
        tot = {}
        for st in stages:
            cells = []
            for rk in RANKS:
                r = rows.get((cls, st, rk))
                if not r or not r["crossings"]:
                    cells.append("%25s" % "-")
                    continue
                cells.append("%5.1f %% %7.2f n=%-7d" % (
                    100 * r["crossingsThatChangedAnEdge"] / r["crossings"], 100 * r["edgesChanged"] / max(r["vectors"], 1),
                    r["crossings"]))
                t = tot.setdefault(rk, [0, 0, 0, 0])
                for i, k in enumerate(("crossings", "crossingsThatChangedAnEdge", "edgesChanged", "vectors")):
                    t[i] += r[k]
            print("          %5d  %s" % (st, "  ".join(cells)))
        cells = []
        for rk in RANKS:
            t = tot.get(rk)
            cells.append("%5.1f %% %7.2f n=%-7d" % (100 * t[1] / t[0], 100 * t[2] / max(t[3], 1), t[0]) if t else "%25s" % "-")
        print("            all  %s" % "  ".join(cells))
        n_all = sum(t[0] for t in tot.values())
        if n_all:
            print("          every rank and stage: %.1f %% of %d crossings put some edge, %.2f edges per 100 vectors" % (
                100 * sum(t[1] for t in tot.values()) / n_all, n_all,
                100 * sum(t[2] for t in tot.values()) / max(sum(t[3] for t in tot.values()), 1)))

if a.kernel:
    k = load(a.kernel)
    if k:
        print("\n==== THE KERNEL (%s): %d seeds, %d dimensions, codes of %d words, the bits in the last %d" % (
            os.path.basename(a.kernel), k.get("seeds", 0), k.get("dims", 0), k.get("scanCodeWords", 0), k.get("signWords", 0)))
        print("  two postings in memory of their own, one thread, ns:")
        print("  neighbor  pairs  today, a distance (estimator made in it)  code against code, a pair  the quantizer between two codes, a pair  exact, a distance")
        for t in (k.get("timing") or []) + [k.get("timingOverall") or {}]:
            if not t:
                continue
            print("  %8s  %5d  %41.1f  %25.1f  %39.1f  %17.1f" % (
                t.get("neighborRank") or "all", t.get("pairsOfPostings", 0), t.get("todayNsADistance", 0),
                t.get("codeCodeNsAPair", 0), t.get("quantizerCodeCodeNsAPair", 0), t.get("exactNsADistance", 0)))
        print("  how many candidates to keep by code not to lose neighbors: the mean over the vectors of the share of their")
        print("  neighbors of the block within the best kept (in brackets, the share of all the neighbors together)")
        kinds = {"nearest16": "its 16 nearest exact among the other postings of the block",
                 "improveTheWorstEdge": "those of the other postings nearer than its worst edge of today"}
        for row in k.get("keep") or []:
            if row["kernel"] == "hoy":
                print("\n  blocks of %d, %s: %d vectors, %.1f neighbors each" % (
                    row["postingsABlock"], kinds.get(row["neighbors"], row["neighbors"]), row["vectors"],
                    row["neighborsInAll"] / max(row["vectors"], 1)))
                print("    kept     %s" % "  ".join("%16d" % c for c in row["kept"]))
            print("    %-7s  %s" % (row["kernel"], "  ".join(
                "%6.2f %% (%5.2f)" % (100 * m, 100 * p) for m, p in zip(row["meanShareAVector"], row["shareOfAll"]))))
        for row in k.get("keep") or []:
            if row["kernel"] != "cc" or 64 not in row["kept"]:
                continue
            lost = 100 * (1 - row["meanShareAVector"][row["kept"].index(64)])
            print("  code against code with 64 kept, blocks of %d, %s: %.2f %% of the neighbors lost%s" % (
                row["postingsABlock"], row["neighbors"], lost,
                ": MORE THAN 2 %, the runs with the prefilter are a lower bound" if lost > 2 else ""))
