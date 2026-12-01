# Reads parts 3 and 4 of the healing by blocks (the JSON of TestSimTime, one
# file per invocation), in Markdown and in the report's Spanish
# (bench-report.md, "Sanado por bloques, partes 3 y 4: el comportamiento en el
# tiempo y la comparación con HFresh desde cero", 2026-11-30 08:08, and its
# amendment "partes 3 y 4 a 1M: enmienda antes de escribir su código",
# 2026-12-01 05:10). Per run, the table of its checkpoints; then the
# deliverables of the pre-registration, computed here and not by the test:
#   tiempo hasta bueno   from the end of the arrivals until the loads at 0.95
#                        and at 0.99 stay within 20 % (and 10 %) of those of
#                        the settled index of the same run, both at once and
#                        at every checkpoint after; 0 if they were within at
#                        the end of the arrivals
#   tiempo hasta asentado from the end of the arrivals until no posting is
#                        open; and the waits of every vector settled, p50, p90
#                        and p99
#   ritmo máximo         by mechanism, W and policy: a rate holds if at the
#                        end of the arrivals, the whole set present, the loads
#                        are within 5 % of today at 0.95 and 10 % at 0.99; the
#                        maximum lies between the highest rate that holds and
#                        the lowest above it that does not, with the share
#                        pending beside, no interpolation
#   W solo escala        by mechanism, rate and policy, the curves of W = 1, 4
#                        and 8 against clock × W: the recall at ef 20 within
#                        0.002 and the share pending within one point, every
#                        pair, interpolating each curve linearly over the
#                        stretch of clock × W the two share
#   qué política gana    by mechanism, W and rate, at the end of the arrivals:
#                        the policy with the best recall of recent vectors (at
#                        ef 20) and the least backlog, only if it beats the next
#                        one in both by more than a repeat moves (the run given
#                        twice across the files)
#   parte 4              at the instants of HFresh, in both readings of the
#                        clock: present and pending, recall and loads at 0.95
#                        and 0.99, and the latency estimated by the line of the
#                        grown index (--warm, --cold) next to that measured of
#                        HFresh at the same recall (--hfresh95, --hfresh99)
# The machine was used between two checkpoints when the seconds it had gone
# unused at the second are fewer than the seconds between the two: the run is
# then touched.
# Usage: python3 -I -B time.py run.json [more.json ...] [--size 1M]
#   --dump FILE     also a JSON with the points of every run, for charts
#   --touched       print only the runs to run again, separated by commas
#   --same B.json   print only, for every run of the first file that B has
#                   too, whether the lists and the searches are the same at
#                   every checkpoint; when B is a JSON of TestSimHeal, the
#                   pieces check: every run pieces:mech of the first file
#                   against the arm of B it is, checkpoint by label and phase
#                   (the runs of parts 3 and 4 are never the same twice: their
#                   clock is of measured CPU)
#   --repeat NAME   the run whose two copies across the files give what a
#                   repeat moves (default batch16:w8:r1:recent)
import argparse
import json
import sys

ap = argparse.ArgumentParser()
ap.add_argument("runs", nargs="+")
ap.add_argument("--size", default="")
ap.add_argument("--over95", type=float, default=5.0)
ap.add_argument("--over99", type=float, default=10.0)
ap.add_argument("--recall-tol", type=float, default=0.002)
ap.add_argument("--pending-tol", type=float, default=0.01)
ap.add_argument("--slack", type=float, default=0.5, help="seconds of slack in telling whether the machine was used")
ap.add_argument("--warm", default="0.20,0.059", help="ms at no load and ms a load, warm, 1 thread")
ap.add_argument("--cold", default="2.21,0.123", help="ms at no load and ms a load, cold, 1 thread")
ap.add_argument("--range", default="18.7,72.4", help="the loads between which the line was measured")
ap.add_argument("--hfresh95", default="3.40,51.96", help="HFresh, ms at 0.95, warm and cold, 1 thread, postings one by one")
ap.add_argument("--hfresh99", default="15.21,182.11", help="HFresh, ms at 0.99, warm and cold")
ap.add_argument("--repeat", default="batch16:w8:r1:recent")
ap.add_argument("--dump")
ap.add_argument("--touched", action="store_true")
ap.add_argument("--same")
a = ap.parse_args()


def pair(s):
    x, y = s.split(",")
    return float(x), float(y)


WARM, COLD, RANGE = pair(a.warm), pair(a.cold), pair(a.range)
HF95, HF99 = pair(a.hfresh95), pair(a.hfresh99)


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


def share(x, d=1):
    if x is None or x != x:
        return "–"
    return num(100 * x, d) + " %"


def dur(s):
    if s is None:
        return "–"
    if s < 120:
        return num(s, 0) + " s"
    if s < 2 * 3600:
        return num(s / 60, 1) + " min"
    return num(s / 3600, 1) + " h"


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        sys.stderr.write("sin datos en %s (%s)\n" % (path, e))
        return None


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


def loads(curve, target):
    p = point(curve, target)
    return p["loads"] if p else None


def over(x, ref):
    if x is None or not ref:
        return None
    return 100 * (x / ref - 1)


def recent_point(cp, ef):
    for p in (cp.get("recentNeighborQueries") or {}).get("search") or []:
        if p.get("ef") == ef:
            return p
    return None


MECH = {"batch": "la regla del lote", "votes": "los votos", "demand": "por demanda"}
POLICY = {"recent": "más recientes", "oldest": "pendientes más antiguos", "touched": "los que tocan las queries"}


def name_of(cfg):
    mech = MECH.get(cfg["mechanism"], cfg["mechanism"])
    if cfg.get("codeKeep"):
        mech += ", forma (%s)" % ("i" if cfg["codeKeep"] == 16 else "ii")
    if cfg["mechanism"] == "demand":
        mech += " (`%s`%s)" % (cfg.get("arm"), ", con su arranque por centroide" if cfg.get("boot") else "")
    if cfg["part"] == "pieces":
        return "comprobación de las piezas, %s" % mech
    parts = [mech, "W = %d" % cfg["workers"]]
    if cfg["part"] == "part3":
        parts.append("ritmo %s" % num(cfg.get("rateTimesAnchorAndWorkers"), 1 if cfg.get("rateTimesAnchorAndWorkers") % 1 else 0))
    if cfg.get("policy"):
        parts.append(POLICY.get(cfg["policy"], cfg["policy"]))
    return ("desde cero: " if cfg["part"] == "part4" else "") + ", ".join(parts)


def key_without(cfg, field):
    """The run's words without one of them, to group runs that differ in it."""
    k = {"mechanism": cfg["mechanism"], "codeKeep": cfg.get("codeKeep"), "workers": cfg["workers"],
         "rate": cfg.get("rateTimesAnchorAndWorkers"), "policy": cfg.get("policy") or "", "part": cfg["part"]}
    k.pop(field)
    return tuple(sorted(k.items()))


def touched_of(run):
    hits, unknown = [], 0
    prev_label, prev_unix = "el arranque de la corrida", run.get("startUnix")
    for cp in run.get("checkpoints") or []:
        idle, unix = cp.get("hidIdleSeconds"), cp.get("unix")
        if idle is None or idle < 0 or prev_unix is None or unix is None:
            unknown += 1
        elif idle + a.slack < unix - prev_unix:
            hits.append((prev_label, cp["label"], idle, unix - prev_unix))
        prev_label, prev_unix = cp["label"], unix
    return hits, unknown


def end_of_arrivals(run):
    """The checkpoint at the end of the arrivals: the last of phase arrivals
    with every vector arrived (part 3), or arrived (part 4)."""
    for cp in run.get("checkpoints") or []:
        if cp["phase"] in ("arrivals", "arrived") and cp.get("arrivedShare", 0) >= 1:
            return cp
    return None


def settled_of(run):
    for cp in run.get("checkpoints") or []:
        if cp["phase"] == "settled":
            return cp
    return None


def per_vector(cp, what):
    n = cp.get("arrived") or 0
    if not n:
        return None
    cost = cp.get("cost") or {}
    if what == "cpu":
        return 1e3 * cost.get("healCpuSeconds", 0) / n
    return cost.get("postingsLoaded", 0) / n


def row_of(res, run, cp):
    today = (res.get("today") or {}).get("search")
    s = cp.get("search") or {}
    e20, e160 = at_ef(s, 20), at_ef(s, 160)
    r20, r160 = recent_point(cp, 20), recent_point(cp, 160)
    back, waits, cost = cp.get("backlog") or {}, cp.get("waits") or {}, cp.get("cost") or {}
    w = run["config"]["workers"]
    big = cost.get("bigBlockCpuSeconds", 0) / cost["healCpuSeconds"] if cost.get("healCpuSeconds") else None
    return {
        "label": cp["label"], "phase": cp["phase"], "clock": cp.get("clockSeconds"),
        "clockW": cp.get("clockSeconds", 0) * w, "clock2": cp.get("sharedClockSeconds"), "readings": cp.get("readings"),
        "arrived": cp.get("arrived"), "present": cp.get("present"), "full": cp.get("fullSet"),
        "loads95": loads(s, 0.95), "loads99": loads(s, 0.99), "ef95": (point(s, 0.95) or {}).get("ef"),
        "ef99": (point(s, 0.99) or {}).get("ef"),
        "over95": over(loads(s, 0.95), loads(today, 0.95)) if cp.get("fullSet") else None,
        "over99": over(loads(s, 0.99), loads(today, 0.99)) if cp.get("fullSet") else None,
        "recall20": e20 and e20["recall"], "recall160": e160 and e160["recall"],
        "recentQueries": (cp.get("recentNeighborQueries") or {}).get("queries"),
        "recentQ20": r20 and r20["recall"], "recentQ160": r160 and r160["recall"],
        "recentRecall20": r20 and r20["recentRecall"], "recentRecall160": r160 and r160["recentRecall"],
        "recent": back.get("recentVectors"), "open": back.get("openPostings"), "oldestWait": back.get("oldestWaitSeconds"),
        "pendingIndex": back.get("pendingShareOfTheIndex"), "pendingArrived": back.get("pendingShareOfTheArrived"),
        "settled": waits.get("settled"), "p50": waits.get("p50"), "p90": waits.get("p90"), "p99": waits.get("p99"),
        "cpuMs": per_vector(cp, "cpu"), "loadsPer": per_vector(cp, "loads"), "steps": cost.get("steps"),
        "bigShare": big, "triggered": cost.get("trafficTriggered"), "dropped": cost.get("trafficDropped"),
        "ownSearches": cost.get("ownSearches"), "exactTruth": cp.get("queriesWithExactTruth"),
        "seconds": cp.get("seconds"), "unix": cp.get("unix"), "idle": cp.get("hidIdleSeconds"),
    }


def time_to_good(run, limit):
    """Seconds from the end of the arrivals until the loads at 0.95 and at
    0.99 stay within limit per cent of those of the settled index of the run,
    and the label it happens at; None if the run did not settle or never got
    there."""
    end, done = end_of_arrivals(run), settled_of(run)
    if not end or not done:
        return None, "sin asentar"
    s95, s99 = loads(done["search"], 0.95), loads(done["search"], 0.99)
    if s95 is None or s99 is None:
        return None, "el índice asentado no llega"
    after = [cp for cp in run["checkpoints"] if cp["index"] >= end["index"]]

    def within(cp):
        x95, x99 = loads(cp["search"], 0.95), loads(cp["search"], 0.99)
        return x95 is not None and x99 is not None and x95 <= s95 * (1 + limit / 100) and x99 <= s99 * (1 + limit / 100)

    for i, cp in enumerate(after):
        if all(within(c) for c in after[i:]):
            return max(0.0, cp["clockSeconds"] - end["clockSeconds"]), cp["label"]
    return None, "no llega"


def interp(curve, x):
    """Linear interpolation of a curve of (x, y) sorted by x."""
    for (x0, y0), (x1, y1) in zip(curve, curve[1:]):
        if x0 <= x <= x1:
            return y0 if x1 == x0 else y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return None


def curve_gap(c1, c2):
    """The largest gap between two curves over the stretch of x they share."""
    if len(c1) < 2 or len(c2) < 2:
        return None
    lo, hi = max(c1[0][0], c2[0][0]), min(c1[-1][0], c2[-1][0])
    xs = sorted({x for x, _ in c1 + c2 if lo <= x <= hi})
    gaps = []
    for x in xs:
        y1, y2 = interp(c1, x), interp(c2, x)
        if y1 is not None and y2 is not None:
            gaps.append(abs(y1 - y2))
    return max(gaps) if gaps else None


# ---- --same ----
if a.same:
    first, second = load(a.runs[0]), load(a.same)
    if not first or not second:
        sys.exit(2)
    if "arms" in second:
        # The pieces check against TestSimHeal.
        arms = {arm["arm"]: arm for arm in second.get("arms") or []}
        for run in first.get("runs") or []:
            cfg = run["config"]
            if cfg["part"] != "pieces":
                continue
            arm = arms.get(cfg["arm"])
            if not arm:
                print("%s: el brazo %s no está en %s" % (run["run"], cfg["arm"], a.same))
                continue
            theirs = {(cp["label"], cp["phase"]): cp for cp in arm.get("checkpoints") or []}
            mine = run.get("checkpoints") or []
            common = [(cp, theirs[(cp["label"], cp["phase"])]) for cp in mine if (cp["label"], cp["phase"]) in theirs]
            lists = ["%s %s" % (cp["label"], cp["phase"]) for cp, o in common if cp["lists"] != o["lists"]]
            search = ["%s %s" % (cp["label"], cp["phase"]) for cp, o in common if cp["search"] != o["search"]]
            bursts = sorted({cp["label"] for cp, _ in common if cp["label"] != "b0"}, key=lambda x: int(x[1:]))
            if lists or search:
                print("%s frente a %s de TestSimHeal: DISTINTO en las %d medidas comunes: las listas en %d (la primera, %s) y las búsquedas en %d (la primera, %s)" % (
                    run["run"], cfg["arm"], len(common), len(lists), lists[0] if lists else "ninguna", len(search),
                    search[0] if search else "ninguna"))
            else:
                print("%s frente a %s de TestSimHeal: igual en las %d medidas comunes (%d y %d), de b0 a %s, las %d ráfagas: las listas y las búsquedas" % (
                    run["run"], cfg["arm"], len(common), len(mine), len(arm.get("checkpoints") or []),
                    bursts[-1] if bursts else "–", len(bursts)))
        sys.exit(0)
    others = {run["run"]: run for run in second.get("runs") or []}
    for run in first.get("runs") or []:
        other = others.get(run["run"])
        if not other:
            print("%s: no está en %s" % (run["run"], a.same))
            continue
        mine, theirs = run.get("checkpoints") or [], other.get("checkpoints") or []
        both = min(len(mine), len(theirs))
        lists = [mine[i]["label"] for i in range(both) if mine[i]["lists"] != theirs[i]["lists"]]
        search = [mine[i]["label"] for i in range(both) if mine[i]["search"] != theirs[i]["search"]]
        expect = "tiene que dar lo mismo" if run["config"]["part"] == "pieces" else "su reloj es de CPU medida: no se espera igual"
        if lists or search:
            print("%s: DISTINTO en las %d medidas comunes: las listas en %d (la primera, %s) y las búsquedas en %d (la primera, %s); %s" % (
                run["run"], both, len(lists), lists[0] if lists else "ninguna", len(search), search[0] if search else "ninguna", expect))
        else:
            print("%s: igual en las %d medidas comunes (%d y %d): las listas y las búsquedas; %s" % (
                run["run"], both, len(mine), len(theirs), expect))
    sys.exit(0)

# ---- --touched ----
if a.touched:
    again = []
    for path in a.runs:
        for run in (load(path) or {}).get("runs") or []:
            if touched_of(run)[0] and run["run"] not in again:
                again.append(run["run"])
    print(",".join(again))
    sys.exit(0)

# ---- the tables ----
files = [(path, load(path)) for path in a.runs]
files = [(p, r) for p, r in files if r]
# A run given in more than one file: the first untouched copy is the one read;
# two copies give what a repeat moves.
copies = {}
for path, res in files:
    for run in res.get("runs") or []:
        copies.setdefault(run["run"], []).append((path, res, run))
chosen = {}
for name, lst in copies.items():
    clean = [x for x in lst if not touched_of(x[2])[0] and not x[2].get("unfinished")]
    chosen[name] = (clean or lst)[0]

dump = []
size = a.size + ": " if a.size else ""
for path, res in files:
    cfg = res.get("config") or {}
    today = (res.get("today") or {}).get("search")
    t95, t99 = point(today, 0.95), point(today, 0.99)
    t20, t160 = at_ef(today, 20), at_ef(today, 160)
    q = res.get("queries") or {}
    print("**%s%s, %s vectores en %s postings; parte de %s vectores y llegan %s. Queries: globales %s, vecinos recientes %s, tráfico %s.**" % (
        size, path.split("/")[-1], num(res.get("vectors"), 0), num(res.get("livePostings"), 0), num(res.get("startVectors"), 0),
        num(res.get("vectors", 0) - res.get("startVectors", 0), 0), "%d a %d" % (q["global"][0], q["global"][1] - 1) if q.get("global") else "–",
        "%d a %d" % (q["recentNeighbourPool"][0], q["recentNeighbourPool"][1] - 1) if q.get("recentNeighbourPool") else "–",
        "%d a %d" % (q["traffic"][0], q["traffic"][1] - 1) if q.get("traffic") else "–"))
    print()
    print("- **El índice de hoy, en la misma invocación:** %s cargas a 0.95 (ef %s) y %s a 0.99 (ef %s); recall %s con ef 20 y %s con ef 160." % (
        num(t95["loads"]) if t95 else "–", t95["ef"] if t95 else "–", num(t99["loads"]) if t99 else "–", t99["ef"] if t99 else "–",
        num(t20["recall"], 4) if t20 else "–", num(t160["recall"], 4) if t160 else "–"))
    print("- **El reloj:** un paso cruza hasta %d × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es %s vectores por segundo y trabajador; desde cero llegan %s por segundo. Tráfico: %d queries por paso lleno, con ef %d; búsquedas propias de por demanda con ef %d. El vaciado se corta a %g veces lo que duran las llegadas." % (
        cfg.get("blocksAStepAWorker", 8), num(cfg.get("anchorVectorsASecondAWorker"), 0), num(cfg.get("zeroVectorsASecond"), 0),
        cfg.get("trafficQueriesAStep", 16), cfg.get("trafficEf", 20), cfg.get("demandOwnSearchEf", 80), cfg.get("drainCutTimesTheArrivals", 4)))
    if cfg.get("maxArrivals"):
        print("- **Humo:** solo llegan %s vectores; el conjunto no llega a ser el entero." % num(cfg["maxArrivals"], 0))
    if res.get("notStarted"):
        print("- **Sin empezar, por la hora:** %s." % ", ".join(res["notStarted"]))
    print()
    for run in res.get("runs") or []:
        rc = run["config"]
        hits, unknown = touched_of(run)
        rows = [row_of(res, run, cp) for cp in run.get("checkpoints") or []]
        ended = run.get("ended") or ""
        if run.get("cut"):
            ended = {"drain": "cortada: el vaciado pasó de %s veces las llegadas" % "%g" % cfg.get("drainCutTimesTheArrivals", 4),
                     "deadline": "cortada por la hora"}.get(run["cut"], run["cut"])
        elif ended == "settled":
            ended = "asentada"
        elif ended == "instants":
            ended = "acabados los instantes"
        if run.get("unfinished"):
            ended = "sin acabar: la invocación terminó antes"
        print("**%s** (`%s`): %s; %d medidas en %s de pared%s." % (
            name_of(rc), run["run"], ended, len(rows), dur(run.get("seconds")),
            "; tocada, %d veces" % len(hits) if hits else ("; no se sabe si tocada" if unknown else "")))
        if rc["part"] != "pieces":
            print("Llegan %s vectores a %s por segundo, en %s simulados%s." % (
                num(run.get("arriving"), 0), num(run.get("vectorsASecond"), 1), num(run.get("arrivalSeconds"), 1),
                "; segunda lectura del reloj %s veces más lenta mientras llegan" % num(run.get("sharedFactor"), 2) if run.get("sharedFactor", 1) > 1 else ""))
        print()
        demand = rc["mechanism"] == "demand"
        part4 = rc["part"] == "part4"
        head = "| medida | reloj, s | reloj × W |"
        if part4:
            head += " segunda lectura, s |"
        head += " llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos |"
        if demand:
            head += " del reloj, en bloques de más de 1 000 postings |"
        head += " pared |"
        print(head)
        print("|" + " --- |" * (head.count("|") - 1))
        for r in rows:
            line = "| %s | %s | %s |" % (r["label"], num(r["clock"], 2), num(r["clockW"], 1))
            if part4:
                line += " %s |" % num(r["clock2"], 2)
            line += " %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s y %s | %s y %s | %s, %s, %s | %s | %s | %s |" % (
                num(r["arrived"], 0), num(r["recent"], 0), num(r["open"], 0), num(r["oldestWait"], 2), share(r["pendingIndex"]),
                num(r["loads95"]) if r["loads95"] is not None else "no llega", num(r["loads99"]) if r["loads99"] is not None else "no llega",
                num(r["recall20"], 4), num(r["recall160"], 4), num(r["recentQueries"], 0), num(r["recentQ20"], 4),
                num(r["recentQ160"], 4), num(r["recentRecall20"], 4), num(r["recentRecall160"], 4), num(r["p50"], 2), num(r["p90"], 2),
                num(r["p99"], 2), num(r["cpuMs"], 3), num(r["loadsPer"], 2), num(r["steps"], 0))
            if demand:
                line += " %s |" % share(r["bigShare"])
            line += " %s |" % dur(r["seconds"])
            print(line)
        print()
        if rc["part"] == "part3":
            end, done = end_of_arrivals(run), settled_of(run)
            good20, at20 = time_to_good(run, 20)
            good10, at10 = time_to_good(run, 10)
            tsettle = done["clockSeconds"] - end["clockSeconds"] if end and done else None
            gate = None
            if end and end.get("fullSet"):
                o95 = over(loads(end["search"], 0.95), loads(today, 0.95))
                o99 = over(loads(end["search"], 0.99), loads(today, 0.99))
                gate = (o95, o99, o95 is not None and o99 is not None and o95 <= a.over95 and o99 <= a.over99)
            final = (done or (run["checkpoints"][-1] if run.get("checkpoints") else {})).get("waits") or {}
            print("- **Al acabar las llegadas** (%s): %s; atraso %s recientes en %s postings, %s del índice; recall de recientes %s con ef 20 y %s con ef 160." % (
                end["label"] if end else "–",
                ("aguanta (%s a 0.95 y %s a 0.99 frente a hoy)" if gate and gate[2] else "no aguanta (%s a 0.95 y %s a 0.99 frente a hoy)") % (pct(gate[0]), pct(gate[1])) if gate else "el conjunto no es el entero",
                num((end or {}).get("backlog", {}).get("recentVectors"), 0), num((end or {}).get("backlog", {}).get("openPostings"), 0),
                share((end or {}).get("backlog", {}).get("pendingShareOfTheIndex")),
                num((recent_point(end, 20) or {}).get("recentRecall") if end else None, 4),
                num((recent_point(end, 160) or {}).get("recentRecall") if end else None, 4)))
            print("- **Tiempo hasta bueno** (desde el fin de las llegadas, frente al índice asentado de la corrida): al 20 %%, %s (%s); al 10 %%, %s (%s). **Hasta asentado:** %s." % (
                num(good20, 1) + " s" if good20 is not None else "–", at20, num(good10, 1) + " s" if good10 is not None else "–", at10,
                num(tsettle, 1) + " s" if tsettle is not None else "sin asentar"))
            print("- **La espera por vector asentado:** p50 %s s, p90 %s s, p99 %s s, sobre %s." % (
                num(final.get("p50"), 2), num(final.get("p90"), 2), num(final.get("p99"), 2), num(final.get("settled"), 0)))
            print()
        if part4:
            print("La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los %s núcleos repartidos, todo %s veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:" % (
                num(cfg.get("sharedCores"), 0), num(run.get("sharedFactor") or 1, 2)))
            print()
            print("| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |")
            print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
            for r in rows:
                if r["phase"] not in ("instant", "arrived", "settled"):
                    continue
                cells = [r["label"], ",".join(str(x) for x in (r["readings"] or [])) or "–",
                         "%s y %s" % (num(r["clock"], 1), num(r["clock2"], 1)), num(r["present"], 0),
                         "%s (%s)" % (num(r["recent"], 0), share(r["pendingIndex"])),
                         "%s y %s" % (num(r["recall20"], 4), num(r["recall160"], 4))]
                for target, hf in ((0.95, HF95), (0.99, HF99)):
                    ld = r["loads95"] if target == 0.95 else r["loads99"]
                    if ld is None:
                        cells += ["no llega", "–", "%s y %s" % (num(hf[0]), num(hf[1]))]
                        continue
                    extra = "" if RANGE[0] <= ld <= RANGE[1] else " (extrapolada)"
                    vs = r["over95"] if target == 0.95 else r["over99"]
                    cells += [num(ld) + (" (%s frente a hoy)" % pct(vs) if vs is not None else ""),
                              "%s y %s%s" % (num(WARM[0] + WARM[1] * ld), num(COLD[0] + COLD[1] * ld), extra),
                              "%s y %s" % (num(hf[0]), num(hf[1]))]
                print("| " + " | ".join(cells) + " |")
            print()
        for row in rows:
            row["run"], row["file"] = run["run"], path
            dump.append(row)

# ---- the deliverables across runs ----
timed = [chosen[name] for name in copies if chosen[name][2]["config"]["part"] == "part3"]
if timed:
    print("**El ritmo máximo que aguanta, por mecanismo, W y política** (al acabar las llegadas, frente al índice de hoy: dentro del %s a 0.95 y del %s a 0.99; sin interpolar):" % (
        pct(a.over95, 0), pct(a.over99, 0)))
    print()
    print("| mecanismo | W | política | ritmos que aguantan | el máximo, entre | pendiente del índice al acabar las llegadas, por ritmo |")
    print("| --- | --- | --- | --- | --- | --- |")
    groups = {}
    for path, res, run in timed:
        groups.setdefault(key_without(run["config"], "rate"), []).append((res, run))
    for key, lst in sorted(groups.items(), key=lambda kv: str(kv[0])):
        d = dict(key)
        rows_ = []
        for res, run in sorted(lst, key=lambda x: x[1]["config"]["rateTimesAnchorAndWorkers"]):
            end = end_of_arrivals(run)
            today = (res.get("today") or {}).get("search")
            holds = None
            if end and end.get("fullSet"):
                o95 = over(loads(end["search"], 0.95), loads(today, 0.95))
                o99 = over(loads(end["search"], 0.99), loads(today, 0.99))
                holds = o95 is not None and o99 is not None and o95 <= a.over95 and o99 <= a.over99
            rows_.append((run["config"]["rateTimesAnchorAndWorkers"], holds, (end or {}).get("backlog", {}).get("pendingShareOfTheIndex")))
        ok = [r for r, h, _ in rows_ if h]
        bad = [r for r, h, _ in rows_ if h is False]
        if not ok and not bad:
            bracket = "sin medida con el conjunto entero"
        elif not ok:
            bracket = "por debajo de %s" % num(min(bad), 1)
        else:
            top = max(ok)
            above = [r for r in bad if r > top]
            bracket = "entre %s y %s" % (num(top, 1), num(min(above), 1)) if above else "%s o más" % num(top, 1)
        mech = MECH.get(d["mechanism"], d["mechanism"]) + (" (%s)" % ("i" if d.get("codeKeep") == 16 else "ii") if d.get("codeKeep") else "")
        print("| %s | %d | %s | %s | %s | %s |" % (
            mech, d["workers"], POLICY.get(d["policy"], d["policy"] or "–"), ", ".join(num(r, 1) for r in ok) or "ninguno", bracket,
            "; ".join("%s: %s" % (num(r, 1), share(p)) for r, _, p in rows_)))
    print()

    print("**W solo escala el reloj** (por mecanismo, ritmo y política: las curvas de cada W contra reloj × W, el recall con ef 20 a menos de %s y la fracción pendiente a menos de %s):" % (
        num(a.recall_tol, 3), share(a.pending_tol, 0)))
    print()
    print("| mecanismo | ritmo | política | W | mayor separación del recall con ef 20 | de la fracción pendiente | solo escala |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    groups = {}
    for path, res, run in timed:
        groups.setdefault(key_without(run["config"], "workers"), []).append(run)
    verdicts = []
    for key, runs in sorted(groups.items(), key=lambda kv: str(kv[0])):
        if len(runs) < 2:
            continue
        d = dict(key)
        curves = {}
        for run in runs:
            w = run["config"]["workers"]
            pts = [(cp["clockSeconds"] * w, at_ef(cp["search"], 20)["recall"] if at_ef(cp["search"], 20) else None,
                    cp["backlog"]["pendingShareOfTheIndex"]) for cp in run["checkpoints"]]
            pts.sort()
            curves[w] = ([(x, y) for x, y, _ in pts if y is not None], [(x, p) for x, _, p in pts])
        ws = sorted(curves)
        gap_r = max([g for i in ws for j in ws if i < j for g in [curve_gap(curves[i][0], curves[j][0])] if g is not None] or [None]) if len(ws) > 1 else None
        gap_p = max([g for i in ws for j in ws if i < j for g in [curve_gap(curves[i][1], curves[j][1])] if g is not None] or [None]) if len(ws) > 1 else None
        scales = gap_r is not None and gap_p is not None and gap_r <= a.recall_tol and gap_p <= a.pending_tol
        verdicts.append(scales)
        mech = MECH.get(d["mechanism"], d["mechanism"]) + (" (%s)" % ("i" if d.get("codeKeep") == 16 else "ii") if d.get("codeKeep") else "")
        print("| %s | %s | %s | %s | %s | %s | %s |" % (
            mech, num(d["rate"], 1), POLICY.get(d["policy"], d["policy"] or "–"), ", ".join(str(w) for w in ws),
            num(gap_r, 4), share(gap_p, 2), "sí" if scales else "no"))
    print()
    if verdicts:
        print("W solo escala el reloj en %d de %d combinaciones: %s." % (
            sum(verdicts), len(verdicts), "en todas, y a 10M y en los votos y por demanda bastan las de W = 8" if all(verdicts) else
            "no en todas: los votos corren las 27 y por demanda también con W = 1 y 4 (TIME_ALL_W=1)"))
        print()

    rep = copies.get(a.repeat) or []
    move = None
    if len(rep) >= 2:
        e1, e2 = end_of_arrivals(rep[0][2]), end_of_arrivals(rep[1][2])
        if e1 and e2:
            m_r = abs((recent_point(e1, 20) or {}).get("recentRecall", 0) - (recent_point(e2, 20) or {}).get("recentRecall", 0))
            m_b = abs(e1["backlog"]["recentVectors"] - e2["backlog"]["recentVectors"])
            move = (m_r, m_b)
            print("**Lo que se mueve una repetición** (`%s`, dos copias, al acabar las llegadas): el recall de recientes con ef 20 %s, el atraso %s recientes." % (
                a.repeat, num(m_r, 4), num(m_b, 0)))
            print()
    print("**Qué política gana** (al acabar las llegadas: mejor recall de recientes con ef 20 y menos atraso, por más de lo que se mueve una repetición):")
    print()
    print("| mecanismo | W | ritmo | por política: recall de recientes con ef 20, atraso | gana |")
    print("| --- | --- | --- | --- | --- |")
    groups = {}
    for path, res, run in timed:
        if run["config"]["mechanism"] == "demand":
            continue
        groups.setdefault(key_without(run["config"], "policy"), []).append(run)
    for key, runs in sorted(groups.items(), key=lambda kv: str(kv[0])):
        d = dict(key)
        vals = []
        for run in runs:
            end = end_of_arrivals(run)
            if not end:
                continue
            vals.append((run["config"]["policy"], (recent_point(end, 20) or {}).get("recentRecall"), end["backlog"]["recentVectors"]))
        win = "–"
        if len(vals) >= 2 and all(v[1] is not None for v in vals):
            best_r = max(vals, key=lambda v: v[1])
            best_b = min(vals, key=lambda v: v[2])
            if best_r[0] == best_b[0]:
                rest = [v for v in vals if v[0] != best_r[0]]
                margin_r = best_r[1] - max(v[1] for v in rest)
                margin_b = min(v[2] for v in rest) - best_b[2]
                if move is None:
                    win = "%s, sin repetición para decirlo" % POLICY[best_r[0]]
                elif margin_r > move[0] and margin_b > move[1]:
                    win = POLICY[best_r[0]]
                else:
                    win = "ninguna: %s es mejor por menos de lo que se mueve una repetición" % POLICY[best_r[0]]
            else:
                win = "ninguna: el mejor recall de recientes y el menor atraso son de políticas distintas"
        mech = MECH.get(d["mechanism"], d["mechanism"]) + (" (%s)" % ("i" if d.get("codeKeep") == 16 else "ii") if d.get("codeKeep") else "")
        print("| %s | %d | %s | %s | %s |" % (mech, d["workers"], num(d["rate"], 1),
                                            "; ".join("%s: %s, %s" % (POLICY[p], num(r, 4), num(b, 0)) for p, r, b in vals), win))
    print()

if a.dump:
    with open(a.dump, "w") as f:
        json.dump(dump, f, indent=1)
