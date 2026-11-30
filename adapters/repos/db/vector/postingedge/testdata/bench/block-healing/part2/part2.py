# Reads parts 1 and 2 of the healing by blocks (the JSON of TestSimHeal), in
# Markdown and in the report's Spanish: heal.py with the kinds of arm of part
# 2 ("Sanado por bloques, parte 2: qué completa la calidad", 2026-11-30) in
# the name of an arm, their costs in columns of their own where an arm has
# them, and the reading of part 2: a way completes the quality if from the
# last burst on no two measures in a row are outside, through every round,
# with a cumulative CPU a vector arrived under that of an insert of today.
# What follows is the header of heal.py, which holds for both. The rule is the one
# pre-registered in bench-report.md ("Sanado por bloques, la investigación:
# ... el pre-registro de la parte 1, el régimen sostenido", 2026-11-30),
# written before any of its data existed:
#   holds   from the last burst on, the loads after healing stay within 5 %
#           of those of the index of today at 0.95 and within 10 % at 0.99;
#   drifts  two healed measures in a row are outside;
#   a jump  one measure outside between two inside is a step of ef: counted,
#           it decides nothing;
#   trend   the least-squares slope of the recall at ef 20 and at ef 160 over
#           the healed measures of the rounds, times the rounds of a whole
#           turnover (1/share: 20); holding, a loss over 0.003 at ef 20 or
#           over 0.0015 at ef 160 is "holds with a trend".
# The machine was used between two measures when the seconds it had gone
# unused at the second are fewer than the seconds between the two: the arm is
# then touched, and its costs are to be measured again.
# Usage: python3 -I -B heal.py part1.json [more.json ...] [--size 1M]
#   --dump FILE     also a JSON with the points of every arm, for charts
#   --touched       print only the arms to run again, separated by commas
#   --same B.json   print only, for every arm of the first file that B has
#                   too, whether the searches and the lists of the two are the
#                   same at every measure (the quality does not depend on the
#                   machine: a run again has to give it back)
#   --members-row-kb 49 --edges-row-kb 9.4   the sizes of the two rows of a
#                   posting at 1M, for the bytes of the "coste completo"
# The arms of 13:43 and 13:47 (bench-report.md, "la cobertura con un alcance
# mayor, y completar al azar con la regla del lote" and "el coste completo de
# los votos"): batch=F and batch=N/m complete with the rule of the batch; the
# own searches with :wide heal by the wide rule of coverage; and every arm
# gets a table "coste completo": the CPU with the votes that planned a block
# and the searches of the centroid graph, and the rows and bytes read.
import argparse
import json
import sys

ap = argparse.ArgumentParser()
ap.add_argument("runs", nargs="+")
ap.add_argument("--size", default="")
ap.add_argument("--over95", type=float, default=5.0)
ap.add_argument("--over99", type=float, default=10.0)
ap.add_argument("--trend20", type=float, default=0.003)
ap.add_argument("--trend160", type=float, default=0.0015)
ap.add_argument("--slack", type=float, default=0.5, help="seconds of slack in telling whether the machine was used")
ap.add_argument("--dump")
ap.add_argument("--touched", action="store_true")
ap.add_argument("--same")
ap.add_argument("--members-row-kb", type=float, default=49.0)
ap.add_argument("--edges-row-kb", type=float, default=9.4)
a = ap.parse_args()


def num(x, d=2):
    """A number in the report's style: a point for the decimals, a space
    every three digits, and the long minus."""
    if x is None or x != x:
        return "–"
    s = "%.*f" % (d, abs(x))
    whole, _, frac = s.partition(".")
    groups = []
    while len(whole) > 3:
        groups.insert(0, whole[-3:])
        whole = whole[:-3]
    groups.insert(0, whole)
    out = " ".join(groups) + ("." + frac if frac else "")
    return ("−" if x < 0 and float(s) != 0 else "") + out


def pct(x, d=1):
    if x is None or x != x:
        return "–"
    return ("+" if x >= 0 else "−") + num(abs(x), d) + " %"


def signed(x, d=4):
    if x is None or x != x:
        return "–"
    return ("+" if x >= 0 else "−") + num(abs(x), d)


def dur(s):
    if s is None:
        return "–"
    if s < 120:
        return num(s, 0) + " s"
    if s < 2 * 3600:
        return num(s / 60, 1) + " min"
    return num(s / 3600, 1) + " h"


def point(curve, target):
    for p in (curve or {}).get("points") or []:
        if abs(p.get("target", 0) - target) < 1e-9:
            return p
    return None


def at_ef(curve, ef):
    for p in (curve or {}).get("grid") or []:
        if p.get("ef") == ef:
            return p
    return None


def over(p, ref):
    if not p or not ref or not ref["loads"]:
        return None
    return 100 * (p["loads"] / ref["loads"] - 1)


def rule_of(cfg):
    """The rule by which an arm of own searches heals a recent vector."""
    if cfg.get("ownOldHealingRule"):
        return "regla vieja (sanado al meter menos de 2 entradas)"
    which = "ancha" if cfg.get("ownWideCoverage") else "estrecha"
    if cfg.get("ownCoverNearestPostings"):
        return "regla de cobertura %s (%d postings, %d sin cruzar, %d bloques)" % (
            which, cfg["ownCoverNearestPostings"], cfg.get("ownCoverUncoveredAtMost", 0), cfg.get("ownCoverExhaustedAfterBlocks", 0))
    return "regla de cobertura " + which


def name_of(cfg):
    if cfg.get("ownSearches"):
        return "búsquedas propias, ef %d%s, %s" % (
            cfg.get("efOfTheOwnSearches", 0), " (el de 0.95)" if cfg.get("ownSearchesAtTheEfOf95") else "", rule_of(cfg))
    kernel = "núcleo de hoy" if cfg["kernel"] == "hoy" else "prefiltro"
    kept = ""
    if cfg["keptByCodeAVector"] != (32 if cfg["kernel"] == "hoy" else 64):
        kept = ", C = %d" % cfg["keptByCodeAVector"]
    holes = {"edges": "solo aristas al asentarse", "held16": "16 entradas, toda pérdida deja hueco",
             "edgeholes": "16 entradas, solo las aristas dejan hueco"}.get(cfg.get("holes"), cfg.get("holes") or "sin modo")
    more = ""
    if cfg.get("pairs") == "votes":
        more += ", parejas por votos"
    if cfg.get("completeNearest"):
        more += ", completa a los mal cubiertos (N = %d, m = %d)" % (cfg["completeNearest"], cfg.get("completeMissing", 0))
    if cfg.get("batchPercent"):
        more += ", completa al azar el %d %% con la regla del lote" % cfg["batchPercent"]
    if cfg.get("batchNearest"):
        more += ", completa con la regla del lote a los mal cubiertos (N = %d, m = %d)" % (cfg["batchNearest"], cfg.get("batchMissing", 0))
    theta = num(cfg["theta"], 2) if round(cfg["theta"], 2) == cfg["theta"] else "%g" % cfg["theta"]
    return "umbral %s, %s, G = %d%s%s, %s" % (theta, kernel, cfg["postingsABlock"], kept, more, holes)


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        sys.stderr.write("sin datos en %s (%s)\n" % (path, e))
        return None


def reference_of(res, cp):
    """The curve a checkpoint is compared with: the index of today, or the
    index of today cut down to the vectors of its burst."""
    if cp.get("fullSet"):
        return (res.get("today") or {}).get("search")
    for ref in res.get("references") or []:
        if ref["label"] == cp.get("reference"):
            return ref["search"]
    return None


def reference_edges(res, cp):
    """The edges of what a checkpoint is compared with."""
    if cp.get("fullSet"):
        return (res.get("today") or {}).get("edges")
    for ref in res.get("references") or []:
        if ref["label"] == cp.get("reference"):
            return ref.get("edges")
    return None


def outside(cp, today):
    """Whether a measure is outside the rule; a recall that is not reached
    is outside."""
    o95 = over(point(cp["search"], 0.95), point(today, 0.95))
    o99 = over(point(cp["search"], 0.99), point(today, 0.99))
    return o95 is None or o99 is None or o95 > a.over95 or o99 > a.over99


def touched_of(arm):
    """The pairs of measures in a row between which the machine was used,
    and how many could not be told."""
    hits, unknown = [], 0
    prev_label, prev_unix = "el arranque del brazo", arm.get("startUnix")
    for cp in arm.get("checkpoints") or []:
        label = "%s %s" % (cp["label"], PHASE.get(cp["phase"], cp["phase"]))
        idle, unix = cp.get("hidIdleSeconds"), cp.get("unix")
        if idle is None or idle < 0 or prev_unix is None or unix is None:
            unknown += 1
        elif idle + a.slack < unix - prev_unix:
            hits.append((prev_label, label, idle, unix - prev_unix))
        prev_label, prev_unix = label, unix
    return hits, unknown


def slope(points):
    """The least-squares slope of y over x."""
    n = len(points)
    if n < 2:
        return None
    mx = sum(x for x, _ in points) / n
    my = sum(y for _, y in points) / n
    den = sum((x - mx) ** 2 for x, _ in points)
    if den == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in points) / den


def verdict_of(res, arm):
    """The verdict of an arm by the rule, and what it rests on."""
    today = (res.get("today") or {}).get("search")
    turn = round(1 / res["share"]) if res.get("share") else 20
    full = [cp for cp in arm.get("checkpoints") or [] if cp["phase"] == "healed" and cp.get("fullSet")]
    rounds = [cp for cp in full if cp["label"].startswith("r")]
    out = {"measures": len(full), "rounds": len(rounds), "outside": [], "jumps": [], "turn": turn}
    flags = [outside(cp, today) for cp in full]
    out["outside"] = [cp["label"] for cp, f in zip(full, flags) if f]
    drift = None
    for i in range(1, len(flags)):
        if flags[i] and flags[i - 1]:
            drift = full[i]["label"]
            break
    for i, f in enumerate(flags):
        if f and 0 < i < len(flags) - 1 and not flags[i - 1] and not flags[i + 1]:
            out["jumps"].append(full[i]["label"])
    trend = {}
    for ef in (20, 160):
        pts = []
        for cp in rounds:
            p = at_ef(cp["search"], ef)
            if p:
                pts.append((int(cp["label"][1:]), p["recall"]))
        s = slope(pts) if len(pts) >= 3 else None
        trend[ef] = None if s is None else -s * turn
    out["loss20"], out["loss160"] = trend[20], trend[160]
    whole = not arm.get("unfinished") and not arm.get("cut") and len(rounds) == res.get("rounds", 0)
    out["whole"] = whole
    tail = bool(flags) and flags[-1] and not (len(flags) > 1 and flags[-2])
    if not full:
        out["verdict"] = "sin decidir: ninguna medida con el conjunto entero"
    elif drift:
        out["verdict"] = "deriva (dos medidas seguidas fuera, la segunda en %s)" % drift
    elif tail:
        out["verdict"] = "sin decidir: la última medida, %s, queda fuera y falta la siguiente" % full[-1]["label"]
    else:
        tendency = (trend[20] is not None and trend[20] > a.trend20) or (trend[160] is not None and trend[160] > a.trend160)
        out["verdict"] = "aguanta con tendencia" if tendency else "aguanta"
        if not whole:
            out["verdict"] += " hasta %s, sin llegar al final" % full[-1]["label"]
    return out


def ended(res, arm):
    cut = arm.get("cut")
    if arm.get("unfinished"):
        return "sin acabar: la invocación terminó antes"
    if not cut:
        return "entero"
    why = {"drift": "por deriva (tres medidas seguidas fuera)", "cost": "por coste (la CPU por vector llegado, dos medidas seguidas)",
           "stall": "por estancamiento (la fracción por bloques, dos rondas seguidas)", "deadline": "por la hora"}.get(cut["reason"], cut["reason"])
    return "cortado %s, tras %s y antes de %s, con %s ms de CPU por vector llegado y el %s %% de las aristas por bloques" % (
        why, cut["after"], cut["before"], num(cut.get("cpuMsAVectorArrivedSoFar"), 3), num(100 * cut.get("shareOfEdgesByBlocks", 0), 1))


PHASE = {"start": "partida", "arrived": "llegada", "healing": "sanando", "healed": "sanada"}


def row_of(res, cp):
    """The numbers of a checkpoint, for the table and for the dump."""
    ref = reference_of(res, cp)
    p95, p99 = point(cp["search"], 0.95), point(cp["search"], 0.99)
    e20, e160 = at_ef(cp["search"], 20), at_ef(cp["search"], 160)
    r20, r160 = at_ef(ref, 20), at_ef(ref, 160)
    work, lists = cp.get("work") or {}, cp["lists"]
    n = work.get("vectors") or 0
    healed = cp["phase"] == "healed"
    crossed = cp["phase"] in ("healed", "healing")
    ref_edges = reference_edges(res, cp)
    row = {
        "label": cp["label"], "phase": cp["phase"], "fullSet": bool(cp.get("fullSet")), "reference": cp.get("reference"),
        "loads95": p95 and p95["loads"], "loads99": p99 and p99["loads"], "ef95": p95 and p95["ef"], "ef99": p99 and p99["ef"],
        "over95": over(p95, point(ref, 0.95)), "over99": over(p99, point(ref, 0.99)),
        "recall20": e20 and e20["recall"], "recall160": e160 and e160["recall"],
        "d20": e20["recall"] - r20["recall"] if e20 and r20 else None,
        "d160": e160["recall"] - r160["recall"] if e160 and r160 else None,
        "shareByBlocks": lists["shareOfEdgesByBlocks"], "edges": lists["edges"], "holes": lists["holes"],
        "edgesOver": 100 * (lists["edges"] / ref_edges - 1) if ref_edges else None,
        "edgesInherited": lists["edgesInherited"], "edgesByBlocks": lists["edgesByBlocks"],
        "edgesProvisional": lists["edgesProvisional"], "ownEntries": lists["entriesOfTheSamePosting"],
        "listsWithHoles": lists["listsWithHoles"],
        "vectorsWithNoEdge": lists["vectorsWithNoEdge"], "vectors": lists["vectors"],
        "arrivalMs": 1e3 * work["arrival"]["cpuSeconds"] / n if n else None,
        "crossMs": 1e3 * (work["crossCpuUserSeconds"] + work["crossCpuSystemSeconds"]) / n if n and crossed else None,
        "postings": work["postingsLoaded"] / n if n and crossed else None,
        "vectorsRead": work["exactVectorsRead"] / n if n and crossed else None,
        "codeDistances": work["codeDistances"] / n if n and crossed else None,
        "exactDistances": work["exactDistances"] / n if n and crossed else None,
        "entries": (work["entriesEntered"] + work["entriesOfTheSamePosting"]) / n if n and crossed else None,
        "reachMean": work["reach"]["mean"] if healed else None, "reachMedian": work["reach"]["median"] if healed else None,
        "reachP90": work["reach"]["p90"] if healed else None, "reachMax": work["reach"]["max"] if healed else None,
        "ranOut": work["reach"]["ranOutOfNeighbors"] if healed else None,
        "blocks": work.get("blocks") if crossed else None, "rounds": work.get("rounds") if crossed else None,
        "planSeconds": work.get("planSeconds") if crossed else None, "seconds": work.get("seconds"),
        "cpuMsSoFar": cp.get("cpuMsAVectorArrivedSoFar"), "hidIdleSeconds": cp.get("hidIdleSeconds"), "unix": cp.get("unix"),
        "loadsSoFar": cp.get("postingsLoadedAVectorArrivedSoFar"),
        "completeChecked": work.get("completionVectorsChecked") if crossed else None,
        "completeBad": work.get("completionVectorsBadlyCovered") if crossed else None,
        "completeBadShare": (work.get("completionVectorsBadlyCovered", 0) / work["completionVectorsChecked"]
                             if crossed and work.get("completionVectorsChecked") else None),
        "completeMs": 1e3 * work.get("completionCpuSeconds", 0) / n if n and crossed else None,
        "completeLoads": work.get("completionPostingsLoaded", 0) / n if n and crossed else None,
        "completeEntries": work.get("completionEntriesEntered", 0) / n if n and crossed else None,
        "ownSearches": work.get("ownSearches") if crossed else None,
        "ownSearchMs": 1e3 * work.get("ownSearchCpuSeconds", 0) / n if n and crossed else None,
        "ownNearestSeconds": work.get("ownNearestPostingsSeconds") if crossed else None,
        "completeDone": work.get("completionVectorsCompleted") if crossed else None,
        "completeDoneShare": (work.get("completionVectorsCompleted", 0) / work["completionVectorsChecked"]
                              if crossed and work.get("completionVectorsChecked") else None),
        "completeMsADone": (1e3 * work.get("completionCpuSeconds", 0) / work["completionVectorsCompleted"]
                            if crossed and work.get("completionVectorsCompleted") else None),
        "completeLoadsADone": (work.get("completionPostingsLoaded", 0) / work["completionVectorsCompleted"]
                               if crossed and work.get("completionVectorsCompleted") else None),
    }
    # The full cost (coste completo), counters only: the votes, and the
    # searches of the centroid graph, of this burst or round.
    if healed:
        lists = work.get("voteFirstHopRecentLists", 0) + work.get("voteFirstHopOldLists", 0)
        used = work.get("voteUsedFirstHopRecentLists", 0) + work.get("voteUsedFirstHopOldLists", 0)
        graphs = [work.get(k) for k in ("nearestGraphDetection", "nearestGraphBatchRule", "nearestGraphCoverage")]
        graphs = [g for g in graphs if g]
        row.update({
            "voteCpu": work.get("voteCpuSeconds", 0), "voteUsedCpu": work.get("voteCpuSeconds", 0) * used / lists if lists else 0,
            "voteRecounts": work.get("voteRecounts", 0), "voteUsedRecounts": work.get("voteUsedRecounts", 0),
            "voteListsRecent": work.get("voteUsedFirstHopRecentLists", 0), "voteListsOld": work.get("voteUsedFirstHopOldLists", 0),
            "voteRowsNoCache": work.get("voteEdgesRowsNoCache", 0) - work.get("voteEdgesRowsNoCacheTheBlockLoads", 0),
            "voteRowsCache": work.get("voteEdgesRowsSeedCache", 0) - work.get("voteEdgesRowsSeedCacheTheBlockLoads", 0),
            "voteRowsNoCacheAll": work.get("voteEdgesRowsNoCache", 0), "voteRowsCacheAll": work.get("voteEdgesRowsSeedCache", 0),
            "graphCpu": sum(g.get("cpuSeconds", 0) for g in graphs), "graphSearches": sum(g.get("searches", 0) for g in graphs),
            "graphAsked": sum(g.get("postingsByBruteForce", 0) for g in graphs),
            "graphAgree": sum(g.get("postingsAlsoByTheGraph", 0) for g in graphs),
            "arrived": cp.get("vectorsArrivedSoFar"),
        })
    hl = work.get("ownHealing") if healed else None
    if hl:
        row.update({
            "ownRule": hl.get("rule"), "ownCovered": hl.get("healedCovered"), "ownExhausted": hl.get("healedExhausted"),
            "ownLeft": hl.get("leftUncovered"), "ownOld": hl.get("healedByTheOldRule"), "ownHealed": hl.get("healed"),
            "ownEdges": hl.get("edgesAHealedVector"), "ownEdgesCovered": hl.get("edgesACoveredVector"),
            "ownEdgesExhausted": hl.get("edgesAnExhaustedVector"), "ownEdgesLeft": hl.get("edgesAVectorLeftUncovered"),
            "ownNoEdge": hl.get("healedWithNoEdge"), "ownBlocks": hl.get("blocksCrossedAHealedVector"),
        })
    for p in cp.get("allQueries") or []:
        row["all%d" % p["ef"]] = p["recall"]
    return row


def full_cost(healed):
    """The full cost of an arm at each healed measure, cumulative from the
    start, a vector arrived: the CPU so far (arrival, crossings, completions,
    own searches) plus the votes that planned a block and the searches of the
    centroid graph; the postings loaded; the rows read, two a posting loaded
    and the edges rows of the votes the block does not load, with no cache
    and with the cache of a seed's pass; and their bytes."""
    out = []
    vote = graph = rows_nc = rows_c = recounts = lists_old = 0.0
    asked = agree = 0
    for r in healed:
        vote += r.get("voteUsedCpu", 0)
        graph += r.get("graphCpu", 0)
        rows_nc += r.get("voteRowsNoCache", 0)
        rows_c += r.get("voteRowsCache", 0)
        recounts += r.get("voteUsedRecounts", 0)
        lists_old += r.get("voteListsOld", 0)
        asked += r.get("graphAsked", 0)
        agree += r.get("graphAgree", 0)
        n = r.get("arrived") or 0
        if not n:
            continue
        loads = r["loadsSoFar"] or 0
        members, edges = a.members_row_kb, a.edges_row_kb
        out.append({
            "label": r["label"], "cpuMs": (r["cpuMsSoFar"] or 0) + 1e3 * (vote + graph) / n, "voteMs": 1e3 * vote / n,
            "graphMs": 1e3 * graph / n, "loads": loads, "voteRowsNoCache": rows_nc / n, "voteRowsCache": rows_c / n,
            "rowsNoCache": 2 * loads + rows_nc / n, "rowsCache": 2 * loads + rows_c / n,
            "kbNoCache": loads * (members + edges) + rows_nc / n * edges, "kbCache": loads * (members + edges) + rows_c / n * edges,
            "recounts": recounts / n, "listsOld": lists_old / n, "agree": 100 * agree / asked if asked else None,
        })
    return out


if a.same:
    first, second = load(a.runs[0]), load(a.same)
    if not first or not second:
        sys.exit(2)
    others = {arm["arm"]: arm for arm in second.get("arms") or []}
    for arm in first.get("arms") or []:
        other = others.get(arm["arm"])
        if other is None and arm["arm"].endswith(":old"):
            # The rule as first written, against the arm of then that had it.
            other = others.get(arm["arm"][:-len(":old")])
            if other:
                print("(%s, frente a %s)" % (arm["arm"], other["arm"]))
        if not other:
            print("%s: no está en %s" % (arm["arm"], a.same))
            continue
        mine, theirs = arm.get("checkpoints") or [], other.get("checkpoints") or []
        both = min(len(mine), len(theirs))
        lists = [mine[i]["label"] + " " + mine[i]["phase"] for i in range(both) if mine[i]["lists"] != theirs[i]["lists"]]
        search = [mine[i]["label"] + " " + mine[i]["phase"] for i in range(both) if mine[i]["search"] != theirs[i]["search"]]
        if lists or search:
            print("%s: DISTINTO en las %d medidas comunes: las listas en %d (la primera, %s) y las búsquedas en %d (la primera, %s)" % (
                arm["arm"], both, len(lists), lists[0] if lists else "ninguna", len(search), search[0] if search else "ninguna"))
        else:
            print("%s: igual en las %d medidas comunes (%d y %d): las listas y las búsquedas" % (arm["arm"], both, len(mine), len(theirs)))
    sys.exit(0)

if a.touched:
    again = []
    for path in a.runs:
        res = load(path)
        for arm in (res or {}).get("arms") or []:
            if touched_of(arm)[0] and arm["arm"] not in again:
                again.append(arm["arm"])
    print(",".join(again))
    sys.exit(0)

dump = []
for path in a.runs:
    res = load(path)
    if not res:
        continue
    today = (res.get("today") or {}).get("search")
    t95, t99 = point(today, 0.95), point(today, 0.99)
    t20, t160 = at_ef(today, 20), at_ef(today, 160)
    limits = res.get("limits") or {}
    size = a.size + ": " if a.size else ""
    print("**%s%s vectores en %s postings, %d queries. Parte de %s vectores; %d ráfagas de %s y %d rondas de recambio.**" % (
        size, num(res.get("vectors"), 0), num(res.get("livePostings"), 0), res.get("queries", 0),
        num(res.get("startVectors"), 0), res.get("bursts", 0), num(res.get("burstVectors"), 0), res.get("rounds", 0)))
    print()
    print("- **El índice de hoy, en la misma corrida:** %s cargas a 0.95 (ef %s) y %s a 0.99 (ef %s); recall %s con ef 20 y %s con ef 160." % (
        num(t95["loads"]) if t95 else "–", t95["ef"] if t95 else "–", num(t99["loads"]) if t99 else "–", t99["ef"] if t99 else "–",
        num(t20["recall"], 4) if t20 else "–", num(t160["recall"], 4) if t160 else "–"))
    print("- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.")
    stops = "- **Las paradas:** calidad fuera por encima de %s a 0.95 o de %s a 0.99" % (
        pct(limits.get("percentOverTodayAt95")), pct(limits.get("percentOverTodayAt99")))
    stops += "; coste, %s ms de CPU por vector llegado" % num(limits["cpuMsAVectorArrived"], 2) if limits.get("cpuMsAVectorArrived") else "; sin límite de coste"
    print(stops + ".")
    if res.get("arrivalMsGiven"):
        print("- **La llegada cuenta %s ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna." % num(res["arrivalMsGiven"], 2))
    else:
        print("- **La llegada del coste acumulado es la medida en la simulación:** la lista provisional y los avisos. No incluye buscar el centroide, que la simulación no hace.")
    if res.get("notStarted"):
        print("- **Sin empezar, por la hora:** %s." % ", ".join(res["notStarted"]))
    print()

    arms = res.get("arms") or []
    verdicts = [verdict_of(res, arm) for arm in arms]
    touched = [touched_of(arm) for arm in arms]

    print("| brazo | veredicto | completa la calidad | CPU y postings cargados por vector llegado, al acabar | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    cost_limit = limits.get("cpuMsAVectorArrived") or 0
    completing = []
    for arm, v, (hits, unknown) in zip(arms, verdicts, touched):
        final = [cp for cp in arm.get("checkpoints") or [] if cp["phase"] == "healed"]
        cpu = final[-1].get("cpuMsAVectorArrivedSoFar") if final else None
        loads = final[-1].get("postingsLoadedAVectorArrivedSoFar") if final else None
        whole = v["whole"] and v["verdict"].startswith("aguanta")
        if not whole:
            completes = "no"
        elif cost_limit and cpu is not None and cpu >= cost_limit:
            completes = "no: la calidad aguanta, pero con más CPU que un insert de hoy"
        else:
            completes = "sí"
            completing.append((cpu, name_of(arm["config"]), loads))
        print("| %s | %s | %s | %s ms y %s | %d | %s | %s | %s | %s | %s | %s |" % (
            name_of(arm["config"]), v["verdict"], completes, num(cpu, 3), num(loads, 2), v["measures"],
            ", ".join(v["outside"]) or "ninguna",
            ", ".join(v["jumps"]) or "ninguno", signed(v["loss20"]) if v["loss20"] is not None else "menos de 3 rondas",
            signed(v["loss160"]) if v["loss160"] is not None else "menos de 3 rondas", ended(res, arm),
            "sí, %d veces" % len(hits) if hits else ("no se sabe" if unknown else "no")))
    print()
    print("Una forma completa la calidad si de la última ráfaga en adelante no quedan dos medidas seguidas fuera, durante todas las rondas, con una CPU acumulada por vector llegado por debajo de la de un insert de hoy%s." % (
        " (%s ms)" % num(cost_limit, 2) if cost_limit else "; esta corrida no lleva ese límite"))
    if completing:
        completing.sort(key=lambda x: (x[0] is None, x[0]))
        print("Entre las que completan, la que menos CPU gasta: %s, con %s ms y %s postings cargados por vector llegado." % (
            completing[0][1], num(completing[0][0], 3), num(completing[0][2], 2)))
    else:
        print("Ninguna de estas completa la calidad.")
    print()
    print("La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las %d rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son %s con ef 20 y %s con ef 160." % (
        verdicts[0]["turn"] if verdicts else 20, num(a.trend20, 4), num(a.trend160, 4)))
    print()

    for arm, v, (hits, unknown) in zip(arms, verdicts, touched):
        cfg = arm["config"]
        print("**%s** (`%s`): %s; %s." % (name_of(cfg), arm["arm"], v["verdict"], ended(res, arm)))
        print()
        cps = arm.get("checkpoints") or []
        if not cps:
            print("Sin ninguna medida.")
            print()
            continue
        completes, own = bool(cfg.get("completeNearest")), bool(cfg.get("ownSearches"))
        batch = bool(cfg.get("batchPercent") or cfg.get("batchNearest"))
        extra = ""
        if completes:
            extra += " | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector"
        if batch:
            extra += " | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado"
        if own:
            extra += " | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado"
        header = "| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90" + extra + " |"
        print(header)
        print("|" + " --- |" * (header.count("|") - 1))
        rows = []
        for cp in cps:
            r = row_of(res, cp)
            rows.append(r)
            cells = [
                r["label"], PHASE.get(r["phase"], r["phase"]), "hoy" if r["fullSet"] else "hoy recortado",
                num(r["loads95"]) if r["loads95"] is not None else "no llega", pct(r["over95"]),
                num(r["loads99"]) if r["loads99"] is not None else "no llega", pct(r["over99"]),
                num(r["recall20"], 4), signed(r["d20"]), num(r["recall160"], 4), signed(r["d160"]), pct(r["edgesOver"]),
                num(100 * r["shareByBlocks"], 1) + " %", num(r["arrivalMs"], 3), num(r["crossMs"], 3), num(r["postings"], 2),
                num(r["reachMedian"], 0), num(r["reachP90"], 0)]
            if completes:
                cells += [num(100 * r["completeBadShare"], 1) + " %" if r["completeBadShare"] is not None else "–",
                          num(r["completeMs"], 3), num(r["completeLoads"], 2)]
            if batch:
                cells += ["%s de %s (%s %%)" % (num(r["completeDone"], 0), num(r["completeChecked"], 0), num(100 * r["completeDoneShare"], 1))
                          if r["completeDoneShare"] is not None else "–",
                          num(r["completeBad"], 0) if cfg.get("batchNearest") else "–",
                          num(r["completeMs"], 3), num(r["completeMsADone"], 3), num(r["completeLoads"], 2),
                          num(r["completeLoadsADone"], 1), num(r["completeEntries"], 1)]
            if own:
                cells += [num(r["ownSearches"], 0), num(r["ownSearchMs"], 3)]
                if r.get("ownRule"):
                    cells += [num(r.get("ownCovered"), 0), num(r.get("ownExhausted"), 0), num(r.get("ownLeft"), 0),
                              num(r.get("ownOld"), 0), num(r.get("ownEdges"), 2),
                              num(r.get("ownEdgesCovered"), 2) if r.get("ownCovered") else "–",
                              num(r.get("ownEdgesExhausted"), 2) if r.get("ownExhausted") else "–",
                              num(r.get("ownEdgesLeft"), 2) if r.get("ownLeft") else "–",
                              num(r.get("ownNoEdge"), 0), num(r.get("ownBlocks"), 2)]
                else:
                    cells += ["–"] * 10
            print("| " + " | ".join(cells) + " |")
        print()
        healed = [r for r in rows if r["phase"] == "healed"]
        if healed:
            te = (res.get("today") or {}).get("edges")
            print("Las listas tras sanar cada medida. Las aristas de hoy son %s, y solo se comparan con ellas las medidas con el conjunto entero." % num(te, 0))
            print()
            print("| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |")
            print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
            for r in [rows[0]] + healed:
                print("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                    r["label"], num(r["edges"], 0), pct(100 * (r["edges"] / te - 1)) if te and r["fullSet"] else "–",
                    num(r["edgesInherited"], 0), num(r["edgesByBlocks"], 0), num(r["ownEntries"], 0), num(r["holes"], 0),
                    num(r["listsWithHoles"], 0), num(r["vectorsWithNoEdge"], 0)))
            print()
            last = healed[-1]
            print("- **Al acabar (%s):** %s ms de CPU y %s postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); %s aristas, el %s %% por bloques; %s huecos; %s vectores sin ninguna arista." % (
                last["label"], num(last["cpuMsSoFar"], 3), num(last["loadsSoFar"], 2), num(last["edges"], 0),
                num(100 * last["shareByBlocks"], 1), num(last["holes"], 0), num(last["vectorsWithNoEdge"], 0)))
            if completes:
                checked = sum(r["completeChecked"] or 0 for r in healed)
                bad = sum(r["completeBad"] or 0 for r in healed)
                print("- **Mal cubiertos:** %s de %s vectores comprobados al asentarse su posting (%s %%), en todas las medidas." % (
                    num(bad, 0), num(checked, 0), num(100 * bad / checked, 1) if checked else "–"))
            if batch:
                checked = sum(r["completeChecked"] or 0 for r in healed)
                done = sum(r["completeDone"] or 0 for r in healed)
                print("- **Completados con la regla del lote:** %s de %s recientes de los postings que se asentaron (%s %%), en todas las medidas%s." % (
                    num(done, 0), num(checked, 0), num(100 * done / checked, 1) if checked else "–",
                    ", marcados mal cubiertos por la detección (N = %d, m = %d)" % (cfg["batchNearest"], cfg.get("batchMissing", 0)) if cfg.get("batchNearest") else ", elegidos al azar por un hash de su id"))
            full = full_cost(healed)
            if full:
                print()
                print("**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con %s KB una fila de miembros y %s KB una de aristas." % (
                    num(a.members_row_kb, 1), num(a.edges_row_kb, 1)))
                print()
                table_rows = []
                for f in full:
                    table_rows.append([f["label"], num(f["cpuMs"], 3), num(f["voteMs"], 3), num(f["graphMs"], 3), num(f["loads"], 2),
                                       num(f["rowsNoCache"], 2), num(f["rowsCache"], 2), num(f["voteRowsNoCache"], 2), num(f["voteRowsCache"], 2),
                                       num(f["kbNoCache"], 0), num(f["kbCache"], 0), num(f["recounts"], 2), num(f["listsOld"], 1),
                                       "%s %%" % num(f["agree"], 1) if f["agree"] is not None else "–"])
                print("| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |")
                print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
                for cells in table_rows:
                    print("| " + " | ".join(cells) + " |")
            reached = [r["label"] for r in healed if r["shareByBlocks"] >= 0.90]
            print("- **El 90 %% de las aristas por bloques:** %s." % ("se alcanza en %s" % reached[0] if reached else "no se alcanza"))
            ran = sum(r["ranOut"] or 0 for r in healed)
            print("- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, %s; postings que agotaron los 320 vecinos que guarda la copia, %s en todas las medidas." % (
                num(max(r["reachMax"] or 0 for r in healed), 0), num(ran, 0)))
        every = [r for r in rows if "all20" in r]
        if every:
            ta = {p["ef"]: p["recall"] for p in (res.get("today") or {}).get("allQueries") or []}
            cells = []
            for r in every:
                cells.append("%s, %s con ef 20 (%s) y %s con ef 160 (%s)" % (
                    r["label"], num(r["all20"], 4), signed(r["all20"] - ta[20]) if 20 in ta else "–",
                    num(r.get("all160"), 4), signed(r["all160"] - ta[160]) if 160 in ta and "all160" in r else "–"))
            print("- **Con las %s queries del dataset** (hoy: %s con ef 20 y %s con ef 160), tras sanar y frente a hoy: %s." % (
                num(res.get("allQueries"), 0), num(ta.get(20), 4), num(ta.get(160), 4), "; ".join(cells)))
        if hits:
            print("- **Tocado:** la máquina se usó %s; sus costes hay que repetirlos." % "; ".join(
                "entre %s y %s (%s s de reposo en %s s)" % (x, y, num(idle, 0), num(gap, 0)) for x, y, idle, gap in hits))
        elif unknown:
            print("- **No se sabe si se tocó:** el reposo de la máquina no se pudo leer en %d medidas." % unknown)
        print()
        dump.append({"file": path, "size": a.size, "arm": arm["arm"], "name": name_of(cfg), "config": cfg,
                     "verdict": v, "ended": ended(res, arm), "touched": len(hits), "points": rows})

if a.dump:
    with open(a.dump, "w") as f:
        json.dump(dump, f, indent=1)
