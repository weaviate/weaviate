# Reads the variant by demand of the healing by blocks (the JSON of
# TestSimDemand and of TestSimZero), in Markdown and in the report's Spanish.
# The reading is the one pre-registered in bench-report.md ("Sanado por
# bloques, variante por demanda: el bloque lo elige una búsqueda", 2026-11-30,
# with the amendment of the three ef of the own searches), written before any
# of its data existed. There is no new gate:
#   wins by the millisecond  from one same start, the run that gets first, in
#           CPU of healing a recent vector, to within 5 % of the loads of the
#           index of today at 0.95 and 10 % at 0.99; if none gets there, the
#           one that is nearest at equal CPU, at 2 and at 4 ms;
#   self-improvement alone  only if the real queries, with no own search,
#           leave healed 90 % or more of the recent vectors within one lap of
#           the healing set.
# The machine was used between two measures when the seconds it had gone
# unused at the second are fewer than the seconds between the two.
# The runs by search heal by the rule of the amendment of 11:58 (covered, or
# exhausted after 8 blocks, or left uncovered when the own searches run out);
# a table says how the healed were healed and the edges they kept. The names
# carry the suffixes: :old, the rule as first written; :cover, only the recent
# vectors a block covers cross; boot+, a pass of blocks by centroid first.
# Usage: python3 -I -B demand.py [runs.json ...] [--zero zero.json] [--size 1M]
#   --warm a,b --cold a,b   the estimated latency of the zero point: a ms and
#                           b ms a posting loaded, a line through two measured
#                           points, for a warm and for a cold index
#   --dump FILE             also a JSON with the points of every run, for charts
#   --touched               print only the runs the machine was used during,
#                           separated by commas
#   --same OTHER.json       whether every run of the first file lists and
#                           searches as the run of the same name in OTHER (or,
#                           for one with :old, as the one without it), at
#                           every measure they have in common
import argparse
import json
import sys

ap = argparse.ArgumentParser()
ap.add_argument("runs", nargs="*")
ap.add_argument("--zero")
ap.add_argument("--size", default="")
ap.add_argument("--over95", type=float, default=5.0)
ap.add_argument("--over99", type=float, default=10.0)
ap.add_argument("--warm")
ap.add_argument("--cold")
ap.add_argument("--slack", type=float, default=0.5, help="seconds of slack in telling whether the machine was used")
ap.add_argument("--dump")
ap.add_argument("--touched", action="store_true")
ap.add_argument("--same")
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


def line_of(text):
    """The line of an estimated latency, "a,b": a ms and b ms a load."""
    if not text:
        return None
    first, _, second = text.partition(",")
    return float(first), float(second)


def latency(line, loads):
    if line is None or loads is None:
        return None
    return line[0] + line[1] * loads


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        sys.stderr.write("sin datos en %s (%s)\n" % (path, e))
        return None


KINDS = {"centroid": "A", "own": "B", "queries": "C", "both": "D", "concentrated": "E", "synthetic": "F"}
BY_CPU = ("centroid", "own", "both")


def name_of(cfg, ef95):
    kind = cfg["kind"]
    ef = ""
    if kind in ("own", "both"):
        ef = "ef %d" % cfg.get("efOfTheOwnSearches", 0)
        if cfg.get("ownSearchesAtTheEfOf95"):
            ef += " (el de 0.95)"
    what = {
        "centroid": "bloques por centroide, G = %d" % cfg.get("postingsABlock", 0),
        "own": "búsquedas propias, " + ef,
        "queries": "las queries reales",
        "both": "las queries reales y después búsquedas propias, " + ef,
        "concentrated": "queries concentradas en diez regiones",
        "synthetic": "el juego sintético",
    }[kind]
    if cfg.get("oldHealingRule"):
        what += ", con la regla vieja (sanado al meter menos de 2 entradas)"
    if cfg.get("onlyTheCoveredCross"):
        what += ", solo cruzan los recientes que el bloque cubre"
    if cfg.get("wideCoverage"):
        what += ", regla de cobertura ancha (%d postings, %d sin cruzar, %d bloques)" % (
            cfg.get("coverNearestPostings", 64), cfg.get("coverUncoveredAtMost", 16), cfg.get("coverExhaustedAfterBlocks", 16))
    if cfg.get("bootFirst"):
        what = "un arranque por centroide y después " + what
    return "%s. %s" % (KINDS[kind], what)


def label_of(r):
    """The label of a measure; the end of the boot pass, in Spanish."""
    return "arranque" if r.get("boot") else r["label"]


def start_of(cfg):
    if cfg["start"] == "z":
        return "desde cero"
    return "desde el %s %% más reciente con lista provisional y avisos" % num(100 * cfg.get("recentShare", 0), 0)


def inside(cp, today):
    """Whether a measure is within the rule; a recall not reached is not."""
    o95 = over(point(cp["search"], 0.95), point(today, 0.95))
    o99 = over(point(cp["search"], 0.99), point(today, 0.99))
    return o95 is not None and o99 is not None and o95 <= a.over95 and o99 <= a.over99


def touched_of(run):
    """The pairs of measures in a row between which the machine was used,
    and how many could not be told."""
    hits, unknown = [], 0
    prev_label, prev_unix = "el arranque", run.get("startUnix")
    for cp in run.get("checkpoints") or []:
        idle, unix = cp.get("hidIdleSeconds"), cp.get("unix")
        if idle is None or idle < 0 or prev_unix is None or unix is None:
            unknown += 1
        elif idle + a.slack < unix - prev_unix:
            hits.append((prev_label, cp["label"], idle, unix - prev_unix))
        prev_label, prev_unix = cp["label"], unix
    return hits, unknown


def ended(run):
    cut = run.get("cut")
    if run.get("unfinished"):
        return "sin acabar: la invocación terminó antes"
    if cut:
        why = {"cost": "por coste, con la calidad fuera", "stall": "por estancamiento, con la calidad fuera",
               "deadline": "por la hora", "cap": "por el tope de bloques del humo"}.get(cut["reason"], cut["reason"])
        return "cortada %s, en %s, con %s ms de CPU de sanar por reciente" % (
            why, cut["at"], num(cut.get("healingCpuMsARecentVector"), 3))
    return {"healed": "entera: no queda ningún reciente por sanar",
            "queries": "entera: hasta el último punto de su juego de queries"}.get(run.get("ended"), "entera")


def row_of(res, run, cp):
    """The numbers of a checkpoint, for the tables and for the dump."""
    today = (res.get("today") or {}).get("search")
    n = run.get("recentVectorsOfTheStart") or 0
    cost, cov, blocks = cp["cost"], cp["coverage"], cp["blocksSince"]
    p95, p99 = point(cp["search"], 0.95), point(cp["search"], 0.99)
    e20, e160 = at_ef(cp["search"], 20), at_ef(cp["search"], 160)
    t20, t160 = at_ef(today, 20), at_ef(today, 160)
    healed = cov["healed"]
    cpu = cost["crossCpuSeconds"] + cost["ownSearchCpuSeconds"]
    row = {
        "label": cp["label"], "queries": cp["queriesRun"], "triggered": cp["queriesThatTriggered"],
        "ownSearches": cp["ownSearches"], "queriesSince": cp["queriesRunSince"],
        "triggeredSince": cp["queriesThatTriggeredSince"], "repeated": bool(cp.get("queriesRepeat")),
        "cpuMs": cp["healingCpuMsARecentVector"], "searchMs": 1e3 * cost["ownSearchCpuSeconds"] / n if n else None,
        "cpuMsAHealed": 1e3 * cpu / healed if healed else None,
        "crossMsATrigger": 1e3 * cost["crossCpuSeconds"] / cp["queriesThatTriggered"] if cp["queriesThatTriggered"] else None,
        "loads95": p95 and p95["loads"], "loads99": p99 and p99["loads"],
        "over95": over(p95, point(today, 0.95)), "over99": over(p99, point(today, 0.99)),
        "recall20": e20 and e20["recall"], "recall160": e160 and e160["recall"],
        "d20": e20["recall"] - t20["recall"] if e20 and t20 else None,
        "d160": e160["recall"] - t160["recall"] if e160 and t160 else None,
        "inside": inside(cp, today), "shareHealed": cov["shareHealed"], "healed": healed,
        "stillRecent": cov["stillRecent"], "onNotices": cov["stillOnNotices"], "badlyConnected": cp["badlyConnected"],
        "edgesOver": cp["edgesOverTodayPercent"], "edges": cp["lists"]["edges"],
        "blocks": blocks["blocks"], "postingsMean": blocks["postingsABlock"]["mean"],
        "postingsMedian": blocks["postingsABlock"]["median"], "postingsP90": blocks["postingsABlock"]["p90"],
        "crossingMean": blocks["vectorsThatCrossABlock"]["mean"], "crossingMedian": blocks["vectorsThatCrossABlock"]["median"],
        "crossingP90": blocks["vectorsThatCrossABlock"]["p90"], "crossMs": blocks["cpuMsACrossing"],
        "ownSearchMs": blocks["cpuMsAnOwnSearch"], "ownSearchesSince": blocks["ownSearches"],
        "codeARecent": cost["codeDistances"] / n if n else None, "exactARecent": cost["exactDistances"] / n if n else None,
        "codeAHealed": cost["codeDistances"] / healed if healed else None,
        "exactAHealed": cost["exactDistances"] / healed if healed else None,
        "hidIdleSeconds": cp.get("hidIdleSeconds"), "unix": cp.get("unix"),
        "boot": bool(cp.get("afterTheBootPass")),
        "recentCrossed": cost.get("recentVectorsThatCrossed", 0), "recentWaited": cost.get("recentVectorsThatWaited", 0),
        "nearestSeconds": cost.get("nearestPostingsSeconds", 0),
        "bootCpuMs": 1e3 * cost.get("bootCpuSeconds", 0) / n if n and cost.get("bootCpuSeconds") else None,
        "bootBlocks": cost.get("bootBlocks"),
    }
    graph = cost.get("nearestThroughTheCentroidGraph")
    if graph:
        row["graphSearches"], row["graphCpuMs"] = graph.get("searches", 0), 1e3 * graph.get("cpuSeconds", 0)
        row["graphAgree"] = 100 * graph.get("postingsAlsoByTheGraph", 0) / graph["postingsByBruteForce"] if graph.get("postingsByBruteForce") else None
    hl = cp.get("healing")
    if hl:
        row.update({
            "rule": hl.get("rule"), "healedCovered": hl.get("healedCovered"), "healedExhausted": hl.get("healedExhausted"),
            "leftUncovered": hl.get("leftUncovered"), "healedOld": hl.get("healedByTheOldRule"),
            "healedAll": hl.get("healed"), "edgesAHealed": hl.get("edgesAHealedVector"),
            "edgesACovered": hl.get("edgesACoveredVector"), "edgesAnExhausted": hl.get("edgesAnExhaustedVector"),
            "edgesALeft": hl.get("edgesAVectorLeftUncovered"), "edgesAOld": hl.get("edgesAVectorHealedByTheOldRule"),
            "healedNoEdge": hl.get("healedWithNoEdge"), "blocksAHealed": hl.get("blocksCrossedAHealedVector"),
            "leftProvisional": hl.get("leftUncoveredOnTheirProvisionalList", 0),
        })
    for key, name in (("recentThatCrossABlock", "recentCross"), ("recentThatWaitABlock", "recentWait")):
        spread = blocks.get(key)
        if spread:
            row[name + "Mean"], row[name + "Median"], row[name + "P90"] = spread["mean"], spread["median"], spread["p90"]
    for side, key in (("In", "coverageInsideTheRegions"), ("Out", "coverageOutsideTheRegions")):
        c = cp.get(key)
        if c:
            row["share" + side], row["recents" + side] = c["shareHealed"], c["recentVectorsOfTheStart"]
            row["onNotices" + side] = c["stillOnNotices"]
    for side, key in (("In", "measuringQueriesInside"), ("Out", "measuringQueriesOutside")):
        r = cp.get(key)
        if r:
            row["queries" + side] = r["queries"]
            for p in r.get("search") or []:
                row["recall%d%s" % (p["ef"], side)] = p["recall"]
    return row


def quality_cells(r):
    return [num(r["loads95"]) if r["loads95"] is not None else "no llega", pct(r["over95"]),
            num(r["loads99"]) if r["loads99"] is not None else "no llega", pct(r["over99"]),
            num(r["recall20"], 4), signed(r["d20"]), num(r["recall160"], 4), signed(r["d160"])]


QUALITY = "0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy"


def table(header, rows):
    print("| " + header + " |")
    print("| " + " | ".join("---" for _ in header.split(" | ")) + " |")
    for cells in rows:
        print("| " + " | ".join(cells) + " |")
    print()


def at_cpu(rows, ms):
    """The first measure at so much CPU of healing a recent vector or more."""
    for r in rows:
        if r["cpuMs"] is not None and r["cpuMs"] >= ms:
            return r
    return None


results = [(path, load(path)) for path in a.runs]
results = [(path, res) for path, res in results if res]

if a.same:
    other_res = load(a.same)
    if not results or not other_res:
        sys.exit(2)
    others = {run["run"]: run for run in other_res.get("runs") or []}
    for run in results[0][1].get("runs") or []:
        name, cfg = run["run"], run["config"]
        against, other = name, others.get(name)
        if other is None and name.endswith(":old"):
            against = name[:-len(":old")]
            other = others.get(against)
        must = cfg["kind"] == "centroid" or bool(cfg.get("oldHealingRule"))
        expect = "tiene que dar lo mismo" if must else "cambia con la enmienda, no se espera igual"
        if not other:
            print("%s: no está en %s (%s)" % (name, a.same, expect))
            continue
        # The measures are paired by the work done when they were taken (the
        # blocks, the own searches and the queries), not by their place: a
        # mark of CPU falls on a different block in another process.
        def work_of(cp):
            return (cp["cost"]["blocks"], cp.get("ownSearches", 0), cp.get("queriesRun", 0))
        mine, theirs = run.get("checkpoints") or [], other.get("checkpoints") or []
        paired = {work_of(cp): cp for cp in theirs}
        common = [(cp, paired[work_of(cp)]) for cp in mine if work_of(cp) in paired]
        lists = [cp["label"] for cp, o in common if cp["lists"] != o["lists"]]
        search = [cp["label"] for cp, o in common if cp["search"] != o["search"]]
        alone = len(mine) - len(common)
        note = "; %d medidas sin pareja con el mismo trabajo hecho (una marca de CPU cayó en otro bloque)" % alone if alone else ""
        if lists or search:
            print("%s frente a %s: DISTINTO en las %d medidas con el mismo trabajo hecho (%d y %d): las listas en %d (la primera, %s) y las búsquedas en %d (la primera, %s)%s; %s" % (
                name, against, len(common), len(mine), len(theirs), len(lists), lists[0] if lists else "ninguna", len(search),
                search[0] if search else "ninguna", note, expect))
        else:
            print("%s frente a %s: igual en las %d medidas con el mismo trabajo hecho (%d y %d), el final entre ellas%s: las listas y las búsquedas; %s" % (
                name, against, len(common), len(mine), len(theirs), note, expect) if common and common[-1][0] is mine[-1] else
                  "%s frente a %s: igual en las %d medidas con el mismo trabajo hecho (%d y %d), sin el final%s: las listas y las búsquedas; %s" % (
                name, against, len(common), len(mine), len(theirs), note, expect))
    sys.exit(0)

if a.touched:
    again = []
    for _, res in results:
        for run in res.get("runs") or []:
            if touched_of(run)[0] and run["run"] not in again:
                again.append(run["run"])
    print(",".join(again))
    sys.exit(0)

dump = []
size = a.size + ": " if a.size else ""
if results:
    res = results[0][1]
    today = (res.get("today") or {}).get("search")
    split = res.get("split") or {}
    t95, t99 = point(today, 0.95), point(today, 0.99)
    t20, t160 = at_ef(today, 20), at_ef(today, 160)
    limits = res.get("limits") or {}
    print("**%s%s vectores en %s postings. Miden %s queries y sanan %s; el juego sintético tiene %s y el concentrado %s%s.**" % (
        size, num(res.get("vectors"), 0), num(res.get("livePostings"), 0), num(split.get("measuringQueries"), 0),
        num(split.get("healingQueries"), 0), num(res.get("syntheticQueries"), 0), num(res.get("concentratedQueries"), 0),
        ", que son vectores del índice tomados al azar de las regiones" if res.get("concentratedAreVectorsOfTheIndex") else ""))
    print()
    print("- **El índice de hoy, con las mismas queries de medir, en la misma corrida:** %s cargas a 0.95 (ef %s) y %s a 0.99 (ef %s); recall %s con ef 20 y %s con ef 160; %s aristas." % (
        num(t95["loads"]) if t95 else "–", t95["ef"] if t95 else "–", num(t99["loads"]) if t99 else "–", t99["ef"] if t99 else "–",
        num(t20["recall"], 4) if t20 else "–", num(t160["recall"], 4) if t160 else "–", num((res.get("today") or {}).get("edges"), 0)))
    print("- **El ef de 0.95,** el de las queries que sanan y el de las búsquedas propias que lo llevan: %s." % res.get("efOf95"))
    regions = res.get("regions") or {}
    print("- **Las regiones:** %d semillas, %s postings cada una y %s en total; de las queries de medir, %s caen dentro y %s fuera." % (
        len(regions.get("seeds") or []), num(regions.get("postingsARegion"), 0), num(regions.get("postingsInAll"), 0),
        num(regions.get("measuringQueriesInside"), 0), num(regions.get("measuringQueriesOutside"), 0)))
    stops = "- **Las paradas:** calidad fuera por encima de %s a 0.95 o de %s a 0.99" % (
        pct(limits.get("percentOverTodayAt95")), pct(limits.get("percentOverTodayAt99")))
    stops += "; coste, %s ms de CPU de sanar por reciente" % num(limits["cpuMsAVectorArrived"], 2) if limits.get("cpuMsAVectorArrived") else "; sin límite de coste"
    print(stops + ".")
    print("- **La CPU de sanar** es la de los cruces más la de las búsquedas propias, por vector reciente del punto de partida. La búsqueda de una query real no cuenta.")
    if split.get("sizeCase") == "10M":
        print("- **Miden %s queries, no 1 000:** estas cifras se comparan con el índice de hoy medido con las mismas, no con las tablas de 1 000." % num(split.get("measuringQueries"), 0))
    print()

# The runs, by starting point.
starts = []
for path, res in results:
    for run in res.get("runs") or []:
        if run["config"]["start"] not in starts:
            starts.append(run["config"]["start"])

for start in starts:
    entries = [(res, run) for _, res in results for run in res.get("runs") or [] if run["config"]["start"] == start]
    first = entries[0][1]
    print("##### %s%s (%s vectores recientes)" % (size, start_of(first["config"]), num(first.get("recentVectorsOfTheStart"), 0)))
    print()
    rows_of = {}
    for res, run in entries:
        rows_of[run["run"]] = [row_of(res, run, cp) for cp in run.get("checkpoints") or []]

    # What every run is, how it ended, and whether the machine was used. A
    # run by search says how its healed were healed: "sanado" by exhaustion
    # or left uncovered is not a good list.
    print("| corrida | acabó | medidas | sanados al acabar | de ellos: por cobertura, agotados, sin cubrir | aristas frente a hoy al acabar | CPU de sanar al acabar, ms por reciente | tocada |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for res, run in entries:
        rows = rows_of[run["run"]]
        hits, unknown = touched_of(run)
        last = rows[-1] if rows else None
        how = "–"
        if last and last.get("rule") == "coverage":
            how = "%s, %s y %s" % (num(last.get("healedCovered"), 0), num(last.get("healedExhausted"), 0), num(last.get("leftUncovered"), 0))
        elif last and last.get("rule"):
            how = "%s por la regla vieja" % num(last.get("healedOld"), 0)
        print("| %s (`%s`) | %s | %d | %s | %s | %s | %s | %s |" % (
            name_of(run["config"], res.get("efOf95")), run["run"], ended(run), len(rows),
            num(100 * last["shareHealed"], 1) + " %" if last else "–", how, pct(last["edgesOver"]) if last else "–",
            num(last["cpuMs"], 3) if last else "–",
            "sí, %d veces" % len(hits) if hits else ("no se sabe" if unknown else "no")))
    print()

    # 1. Quality against the CPU of healing: A, B and D.
    print("**Calidad contra CPU de sanar** (A, B y D). Cada fila es una medida: al pasar la CPU de sanar por reciente de la marca, y al acabar.")
    print()
    for res, run in entries:
        if run["config"]["kind"] not in BY_CPU:
            continue
        print("%s (`%s`): %s." % (name_of(run["config"], res.get("efOf95")), run["run"], ended(run)))
        print()
        table("medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | " + QUALITY + " | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro",
              [[label_of(r), num(r["cpuMs"], 3), num(r["searchMs"], 3)] + quality_cells(r) + [
                  num(100 * r["shareHealed"], 1) + " %", num(r["onNotices"], 0), num(r["badlyConnected"], 0), pct(r["edgesOver"]),
                  "sí" if r["inside"] else "no"] for r in rows_of[run["run"]]])

    # 2. Self-improvement: C, E and F.
    shown = False
    for res, run in entries:
        if run["config"]["kind"] in BY_CPU:
            continue
        if not shown:
            print("**Automejora** (C, E y F). Cada fila es una medida tras ese número de queries; «repetidas» marca las que ya han dado la vuelta a su juego.")
            print()
            shown = True
        flag = ""
        if run.get("queriesAreVectorsOfTheIndex"):
            flag = " Sus queries son vectores del índice, no la distribución de las queries."
        print("%s (`%s`), %s queries antes de repetirse: %s.%s" % (
            name_of(run["config"], res.get("efOf95")), run["run"], num(run.get("queriesOfTheSet"), 0), ended(run), flag))
        print()
        table("queries | repetidas | disparan, desde la medida anterior | " + QUALITY + " | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro",
              [[num(r["queries"], 0) + (", tras el arranque" if r["boot"] else ""), "sí" if r["repeated"] else "no",
                "%s de %s (%s %%)" % (num(r["triggeredSince"], 0), num(r["queriesSince"], 0), num(100 * r["triggeredSince"] / r["queriesSince"], 0)) if r["queriesSince"] else "–"]
               + quality_cells(r) + [num(100 * r["shareHealed"], 1) + " %", num(r["onNotices"], 0), num(r["badlyConnected"], 0),
                                     num(r["cpuMs"], 3), pct(r["edgesOver"]), "sí" if r["inside"] else "no"] for r in rows_of[run["run"]]])
        if run["config"]["kind"] == "concentrated":
            print("Dentro y fuera de las regiones, la misma corrida:")
            print()
            table("queries | recientes dentro | sanados dentro | sobre avisos dentro | recientes fuera | sanados fuera | sobre avisos fuera | queries de medir dentro | su recall con ef 20 | con ef 160 | queries de medir fuera | su recall con ef 20 | con ef 160",
                  [[num(r["queries"], 0), num(r.get("recentsIn"), 0), num(100 * r["shareIn"], 1) + " %" if r.get("shareIn") is not None else "–",
                    num(r.get("onNoticesIn"), 0), num(r.get("recentsOut"), 0),
                    num(100 * r["shareOut"], 1) + " %" if r.get("shareOut") is not None else "–", num(r.get("onNoticesOut"), 0),
                    num(r.get("queriesIn"), 0), num(r.get("recall20In"), 4), num(r.get("recall160In"), 4),
                    num(r.get("queriesOut"), 0), num(r.get("recall20Out"), 4), num(r.get("recall160Out"), 4)] for r in rows_of[run["run"]]])

    # 3. The cost and the triggers.
    print("**Coste y disparos.** Los bloques son los cruzados desde la medida anterior; las CPU por reciente y por sanado, las acumuladas.")
    print()
    for res, run in entries:
        print("%s (`%s`)." % (name_of(run["config"], res.get("efOf95")), run["run"]))
        print()
        table("medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado",
              [[label_of(r), num(r["blocks"], 0),
                "%s, %s, %s" % (num(r["postingsMean"], 1), num(r["postingsMedian"], 0), num(r["postingsP90"], 0)) if r["blocks"] else "–",
                "%s, %s, %s" % (num(r["crossingMean"], 0), num(r["crossingMedian"], 0), num(r["crossingP90"], 0)) if r["blocks"] else "–",
                num(r["crossMs"], 2) if r["blocks"] else "–", num(r["ownSearchesSince"], 0),
                num(r["ownSearchMs"], 2) if r["ownSearchesSince"] else "–", num(r["crossMsATrigger"], 2), num(r["cpuMsAHealed"], 3),
                "%s y %s" % (num(r["codeARecent"], 0), num(r["exactARecent"], 0)),
                "%s y %s" % (num(r["codeAHealed"], 0), num(r["exactAHealed"], 0)) if r["codeAHealed"] is not None else "–"]
               for r in rows_of[run["run"]]])
        boot = run.get("bootPass")
        if boot:
            nb = boot.get("vectors") or 0
            cpu = boot.get("crossCpuUserSeconds", 0) + boot.get("crossCpuSystemSeconds", 0)
            print("El arranque, una pasada de bloques por centroide en la que cada posting es semilla de un bloque: %s bloques en %s rondas, %s ms de CPU de cruces por vector, %s postings cargados por vector, %s s. Su CPU está en la de sanar; sus bloques, en la primera fila." % (
                num(boot.get("blocks"), 0), num(boot.get("rounds"), 0), num(1e3 * cpu / nb, 3) if nb else "–",
                num(boot.get("postingsLoaded", 0) / nb, 2) if nb else "–", num(boot.get("seconds"), 0)))
            print()

    # How the healed were healed: the runs by search, under the rule of the
    # amendment (covered, exhausted, left uncovered) or the rule as first
    # written (:old); with :cover, the recent vectors that waited.
    shown = False
    for res, run in entries:
        if run["config"]["kind"] == "centroid":
            continue
        rows = [r for r in rows_of[run["run"]] if r.get("rule")]
        if not rows:
            continue
        if not shown:
            print("**Cómo quedan sanados** (corridas por búsqueda). Sanado por cobertura: de sus 16 postings más cercanos por centroide, a lo sumo 4 no han estado en un bloque en el que cruzó (con la regla ancha, de sus 64, a lo sumo 16); agotado: 8 bloques sin quedar cubierto (16 con la ancha); sin cubrir: quedaba reciente cuando todos los recientes habían sido query de una búsqueda propia. Las aristas son las que tienen en esa medida.")
            print()
            shown = True
        print("%s (`%s`), regla %s." % (name_of(run["config"], res.get("efOf95")), run["run"],
                                        "vieja" if rows[0]["rule"] != "coverage" else "de cobertura"))
        print()
        table("medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90",
              [[label_of(r) if run["config"]["kind"] in BY_CPU else num(r["queries"], 0) + (", tras el arranque" if r["boot"] else ""),
                num(r.get("healedAll"), 0), num(r.get("healedCovered"), 0), num(r.get("healedExhausted"), 0),
                num(r.get("leftUncovered"), 0), num(r.get("leftProvisional"), 0), num(r.get("healedOld"), 0),
                pct(r["edgesOver"]), num(r.get("edgesAHealed"), 2),
                num(r.get("edgesACovered"), 2) if r.get("healedCovered") else "–",
                num(r.get("edgesAnExhausted"), 2) if r.get("healedExhausted") else "–",
                num(r.get("edgesALeft"), 2) if r.get("leftUncovered") else "–",
                num(r.get("edgesAOld"), 2) if r.get("healedOld") else "–", num(r.get("healedNoEdge"), 0),
                num(r.get("blocksAHealed"), 2), num(r["recentCrossed"], 0), num(r["recentWaited"], 0),
                "%s, %s" % (num(r["recentCrossMean"], 1), num(r["recentCrossP90"], 0)) if r.get("recentCrossMean") is not None and r["blocks"] else "–",
                "%s, %s" % (num(r["recentWaitMean"], 1), num(r["recentWaitP90"], 0)) if r.get("recentWaitMean") is not None and r["blocks"] else "–"]
               for r in rows])
        last = rows[-1]
        if last.get("rule") == "coverage" and last.get("healedAll"):
            bad = (last.get("healedExhausted") or 0) + (last.get("leftUncovered") or 0)
            line = "En la última medida (%s), de %s sanados: %s por cobertura y %s agotados o sin cubrir; el índice tiene %s aristas frente a hoy y %s sanados sin ninguna arista." % (
                label_of(last), num(last.get("healedAll"), 0), num(last.get("healedCovered"), 0), num(bad, 0),
                pct(last["edgesOver"]), num(last.get("healedNoEdge"), 0))
            if bad >= (last.get("healedCovered") or 0):
                line += " **Aquí «sanado» no quiere decir bien:** la mayoría acabaron agotados (%d bloques sin quedar cubiertos) o sin cubrir, y se asentaron con las aristas que tenían." % (
                    run["config"].get("coverExhaustedAfterBlocks") or 8)
            print(line)
            print()
        if rows[-1]["nearestSeconds"]:
            print("Buscar los postings más cercanos de los recientes, fuerza bruta sobre los centroides y fuera de toda CPU: %s s en la corrida (se guardan para la invocación: solo la primera corrida de un punto de partida los busca)." % num(rows[-1]["nearestSeconds"], 1))
            print()
        if rows[-1].get("graphSearches"):
            r = rows[-1]
            print("Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: %s búsquedas, %s ms de CPU cada una, y encuentra el %s %% de los de la fuerza bruta, que es la que decide." % (
                num(r["graphSearches"], 0), num(r["graphCpuMs"] / r["graphSearches"], 4), num(r["graphAgree"], 1)))
            print()

    # The narrow rule and the wide one side by side: each run with :wide next
    # to the same run without it, measure by measure.
    by_name = {run["run"]: (res, run) for res, run in entries}
    pairs = [(by_name[run["run"][:-len(":wide")]], (res, run)) for res, run in entries
             if run["config"].get("wideCoverage") and run["run"][:-len(":wide")] in by_name]
    if pairs:
        print("**La regla estrecha y la ancha, lado a lado.** Cada fila es la misma medida de las dos corridas (la misma marca de CPU, o el mismo número de queries); a la izquierda la estrecha (16 postings, 4 sin cruzar, 8 bloques), a la derecha la ancha (64, 16, 16).")
        print()
        for (nres, narrow_run), (wres, wide_run) in pairs:
            bycpu = narrow_run["config"]["kind"] in BY_CPU
            key = (lambda r: label_of(r)) if bycpu else (lambda r: r["queries"])
            left = {key(r): r for r in rows_of[narrow_run["run"]]}
            right = {key(r): r for r in rows_of[wide_run["run"]]}
            keys = [key(r) for r in rows_of[narrow_run["run"]]] + [key(r) for r in rows_of[wide_run["run"]] if key(r) not in left]

            def order(k):
                """Measures by CPU: the start first, the marks by their ms,
                the end and the stops last; by queries, by their number."""
                if not bycpu:
                    return (0, k)
                if k == "start":
                    return (0, 0)
                if k == "arranque":
                    return (1, 0)
                if k.endswith(" ms"):
                    return (2, float(k[:-3]))
                return (3, 0)
            keys.sort(key=order)
            print("`%s` y `%s`." % (narrow_run["run"], wide_run["run"]))
            print()

            def side(r):
                if r is None:
                    return ["–"] * 7
                return [num(r["cpuMs"], 3), pct(r["over95"]), pct(r["over99"]), pct(r["edgesOver"]),
                        num(r.get("healedCovered"), 0), num(r.get("healedExhausted"), 0), num(r.get("leftUncovered"), 0)]
            table(("medida" if bycpu else "queries") + " | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir",
                  [[str(k) if bycpu else num(k, 0)] + side(left.get(k)) + side(right.get(k)) for k in keys])

    # 4. The reading of the spec.
    print("**Cómo se lee.**")
    reached = []
    for res, run in entries:
        hit = next((r for r in rows_of[run["run"]] if r["inside"]), None)
        if hit:
            reached.append((hit["cpuMs"], run, res, hit))
    by_cpu = [(c, run, res, hit) for c, run, res, hit in reached if run["config"]["kind"] in BY_CPU]
    already = [r for res, run in entries for r in rows_of[run["run"]][:1] if r["inside"]]
    if already:
        print("- **El punto de partida ya está dentro de la puerta** (%s a 0.95 y %s a 0.99 frente a hoy): no hay a dónde llegar, y nadie gana por milisegundo. Al acabar, de A, B y D:" % (
            pct(already[0]["over95"]), pct(already[0]["over99"])))
        for res, run in entries:
            rows = rows_of[run["run"]]
            if run["config"]["kind"] in BY_CPU and rows:
                print("  - %s: %s a 0.95 y %s a 0.99, con %s ms de CPU de sanar por reciente." % (
                    name_of(run["config"], res.get("efOf95")), pct(rows[-1]["over95"]), pct(rows[-1]["over99"]), num(rows[-1]["cpuMs"], 3)))
    elif by_cpu:
        by_cpu.sort(key=lambda x: x[0])
        c, run, res, hit = by_cpu[0]
        print("- **Gana por milisegundo,** de A, B y D: %s, que entra en la puerta en la medida «%s», con %s ms de CPU de sanar por reciente. Detrás: %s." % (
            name_of(run["config"], res.get("efOf95")), hit["label"], num(c, 3),
            "; ".join("%s en «%s» con %s ms" % (name_of(r2["config"], s2.get("efOf95")), h2["label"], num(c2, 3)) for c2, r2, s2, h2 in by_cpu[1:]) or "ninguna otra llega"))
        print("- **La primera medida dentro es una cota por arriba:** la corrida pudo entrar antes, entre esa medida y la anterior.")
    else:
        print("- **Ninguna de A, B y D entra en la puerta.** A igual CPU, a 2 y a 4 ms por reciente (la primera medida con esa CPU o más):")
        for ms in (2, 4):
            near = []
            for res, run in entries:
                if run["config"]["kind"] not in BY_CPU:
                    continue
                r = at_cpu(rows_of[run["run"]], ms)
                if r and r["over95"] is not None and r["over99"] is not None:
                    near.append((max(r["over95"] / a.over95, r["over99"] / a.over99), run, res, r))
            near.sort(key=lambda x: x[0])
            for score, run, res, r in near:
                print("  - a %d ms, %s: %s a 0.95 y %s a 0.99, con %s ms." % (
                    ms, name_of(run["config"], res.get("efOf95")), pct(r["over95"]), pct(r["over99"]), num(r["cpuMs"], 3)))
            if not near:
                print("  - a %d ms, ninguna corrida tiene una medida con las dos cargas." % ms)
        print("  La más cercana es la primera de cada lista: la de menor exceso sobre el 5 % y el 10 %, el mayor de los dos.")
    for res, run in entries:
        if run["config"]["kind"] != "queries":
            continue
        lap = run.get("queriesOfTheSet") or 0
        rows = [r for r in rows_of[run["run"]] if r["queries"] <= lap]
        if rows:
            r = rows[-1]
            alone = r["shareHealed"] >= 0.90
            print("- **La automejora como mecanismo único:** tras %s queries de %s de una vuelta, las queries reales dejan sanado el %s %% de los recientes: %s." % (
                num(r["queries"], 0), num(lap, 0), num(100 * r["shareHealed"], 1),
                "vale" if alone and r["queries"] == lap else ("vale ya antes de acabar la vuelta" if alone else "no vale sola, hace falta el segundo disparador o los bloques por centroide")))
    how = []
    for res, run in entries:
        rows = [r for r in rows_of[run["run"]] if r.get("rule")]
        if rows:
            r = rows[-1]
            old = ", %s por la regla vieja" % num(r.get("healedOld"), 0) if r.get("healedOld") else ""
            how.append("`%s`, %s cubiertos, %s agotados y %s sin cubrir%s, con %s aristas por sanado y %s sanados sin ninguna" % (
                run["run"], num(r.get("healedCovered"), 0), num(r.get("healedExhausted"), 0), num(r.get("leftUncovered"), 0),
                old, num(r.get("edgesAHealed"), 2), num(r.get("healedNoEdge"), 0)))
    if how:
        print("- **Cómo quedan sanados en la última medida:** %s." % "; ".join(how))
    cuts = [(run, res) for res, run in entries if run.get("cut") or run.get("unfinished")]
    if cuts:
        print("- **Cortadas:** %s." % "; ".join("%s, %s" % (name_of(run["config"], res.get("efOf95")), ended(run)) for run, res in cuts))
    for res, run in entries:
        hits, unknown = touched_of(run)
        if hits:
            print("- **Tocada, `%s`:** la máquina se usó %s; sus costes hay que repetirlos." % (run["run"], "; ".join(
                "entre %s y %s (%s s de reposo en %s s)" % (x, y, num(idle, 0), num(gap, 0)) for x, y, idle, gap in hits)))
        elif unknown:
            print("- **No se sabe si se tocó `%s`:** el reposo de la máquina no se pudo leer en %d medidas." % (run["run"], unknown))
    print()
    for res, run in entries:
        dump.append({"size": a.size, "start": start, "run": run["run"], "name": name_of(run["config"], res.get("efOf95")),
                     "config": run["config"], "ended": ended(run), "recents": run.get("recentVectorsOfTheStart"),
                     "touched": len(touched_of(run)[0]), "points": rows_of[run["run"]]})
    not_started = [name for _, res in results for name in res.get("notStarted") or [] if name.split(":")[0] == start]
    if not_started:
        print("Sin empezar, por la hora: %s." % ", ".join(not_started))
        print()

# The zero point.
if a.zero:
    zero = load(a.zero)
    if zero:
        warm, cold = line_of(a.warm), line_of(a.cold)
        print("##### %sel punto cero (%s queries; nada se sana)" % (size, num(zero.get("queries"), 0)))
        print()
        names = {"today": "el índice de hoy", "noEdges": "sin ninguna arista ni aviso"}
        rows = []
        for st in zero.get("states") or []:
            share = st.get("recentShare") or 0
            name = names.get(st["state"])
            if name is None and st["state"].startswith("provisional"):
                name = "el %s %% reciente solo con lista provisional y avisos" % num(100 * share, 0)
            if name is None and st["state"].startswith("bare"):
                name = "el %s %% reciente sin lista ni avisos" % num(100 * share, 0)
            p95, p99, best = point(st["search"], 0.95), point(st["search"], 0.99), st["highestRecall"]
            cells = [name or st["state"], num(st["edges"], 0), num(st["notices"], 0)]
            for p in (p95, p99):
                cells.append("ef %d, %s cargas" % (p["ef"], num(p["loads"])) if p else "no llega")
            cells.append(", ".join(num(g["recall"], 4) for g in st["search"].get("grid") or []))
            cells.append("%s, con ef %d y %s cargas" % (num(best["recall"], 4), best["ef"], num(best["loads"])))
            for line in (warm, cold):
                if line is None:
                    cells.append("–")
                    continue
                cells.append(" y ".join(num(latency(line, p["loads"]), 2) + " ms" if p else "no llega" for p in (p95, p99))
                             + "; al recall más alto, %s ms" % num(latency(line, best["loads"]), 2))
            rows.append(cells)
            dump.append({"size": a.size, "zero": st["state"], "state": st})
        table("estado | aristas | avisos | 0.95 | 0.99 | recall con ef 10, 20, 40, 80, 160 y 320 | recall más alto | latencia estimada en caliente, a 0.95 y a 0.99 | en frío", rows)
        if warm or cold:
            print("La latencia estimada es una recta por dos puntos medidos del índice crecido: %s%s por carga. Fuera del tramo de cargas de esos dos puntos es una extrapolación." % (
                "en caliente, %s ms más %s" % (num(warm[0], 2), num(warm[1], 3)) if warm else "",
                ("; " if warm and cold else "") + ("en frío, %s ms más %s" % (num(cold[0], 2), num(cold[1], 3)) if cold else "")))
            print()

if a.dump:
    with open(a.dump, "w") as f:
        json.dump(dump, f, indent=1)
