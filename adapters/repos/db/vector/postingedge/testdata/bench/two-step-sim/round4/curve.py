# Reads the runs of the simulation by blocks (the JSON of TestSimBlocks) as
# curves, in Markdown and in the report's Spanish: every measured point of
# quality against cumulative cost, the translation into time on this machine
# with 1, 4 and 8 workers, the share of the work against the share of the
# improvement, and what every stage changes. It changes nothing of the gate:
# the verdict is sim6.py's.
#
# The assumptions of the times are those written in the report on the 30th at
# 06:28, before any curve was read:
#   inserted  = vectors * arrival CPU * (caller time over CPU of today's
#               insert) / callers
#   crossings = vectors * CPU of the crossings a vector / workers + the
#               planning of the rounds (one thread, measured)
#   to a point = inserted + crossings to it
import argparse
import json
import os

ap = argparse.ArgumentParser()
ap.add_argument("--runs", nargs="+", required=True)
ap.add_argument("--size", required=True, help="the label of the size, 1M or 10M")
ap.add_argument("--arrival-ms", type=float, required=True)
ap.add_argument("--ratio", type=float, required=True, help="caller time over CPU of today's insert")
ap.add_argument("--callers", type=int, default=8)
ap.add_argument("--hfresh", type=float, nargs=2, required=True, help="inserts a second: to the last insert, to its queues drained")
ap.add_argument("--today", type=float, required=True, help="inserts a second of today's insert, the mean of the growth")
ap.add_argument("--today-burst", type=float, help="inserts a second of today's insert at the full size, for the bursts")
ap.add_argument("--dump", help="a JSON with the points of every curve, for charts")
a = ap.parse_args()

WORKERS = (1, 4, 8)
STAGES = (16, 32, 64, 128, 256)
BAND = {16: "1-16", 32: "17-32", 64: "33-64", 128: "65-128", 256: "129-256"}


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


def over(p, ref):
    if not p or not ref or not ref["loads"]:
        return None
    return 100 * (p["loads"] / ref["loads"] - 1)


def name_of(cfg):
    if cfg["start"] == "z":
        start = "desde cero"
    else:
        start = "el %g %% reciente" % (100 * cfg.get("recentShare", 0))
    mode = ""
    if cfg["start"] != "z":
        mode = ", recientes contra todos" if cfg["mode"] == "rec" else ", todos contra todos"
    variant = "bloque entero" if cfg["variant"] == "whole" else "solo cercanas"
    kernel = "núcleo de hoy" if cfg["kernel"] == "hoy" else "prefiltro"
    upto = "" if cfg["lastStage"] == 256 else ", hasta K = %d" % cfg["lastStage"]
    return "%s%s, %s, %s, G = %d%s" % (start, mode, variant, kernel, cfg["postingsABlock"], upto)


def k_of(cp):
    return "%d%s" % (cp["stage"], "*" if cp.get("partial") else "")


def ended(run):
    cut = run.get("cut")
    if run.get("unfinished"):
        return "sin acabar: la invocación terminó antes"
    if not cut:
        return "completa hasta K = %d" % run["config"]["lastStage"]
    why = {"cost-cpu": "por coste, la CPU", "cost-loads": "por coste, las cargas", "stalled": "por estancamiento",
           "deadline": "por la hora"}.get(cut["reason"], cut["reason"])
    if cut.get("partial"):
        cps = run.get("checkpoints") or []
        part = ""
        if cps and cps[-1].get("pairsOfTheStage"):
            part = ", con %s de sus %s parejas cruzadas" % (
                num(cps[-1]["pairsOfTheStageCrossed"], 0), num(cps[-1]["pairsOfTheStage"], 0))
        return "cortada %s, dentro de la etapa K = %d%s" % (why, cut["stage"], part)
    if not cut["stage"]:
        return "cortada %s, antes de su primera etapa" % why
    return "cortada %s, tras K = %d" % (why, cut["stage"])


def cpu_ms(cp, n):
    return 1e3 * (cp.get("crossCpuUserSeconds", 0) + cp.get("crossCpuSystemSeconds", 0)) / n


def t_insert(n):
    return n * a.arrival_ms * a.ratio / a.callers / 1e3


def t_cross(cp, n, w):
    return n * cpu_ms(cp, n) / w / 1e3 + cp.get("planSeconds", 0)


def within(cp, today, limit):
    for target in (0.95, 0.99):
        o = over(point(cp["search"], target), point(today, target))
        if o is None or o > limit:
            return False
    return True


def share(first, last, here):
    """The share of the drop from the first point to the last that a point has."""
    if first is None or last is None or here is None:
        return None
    total = first - last
    if total <= 0 or total / first < 0.02:
        return None
    return 100 * (first - here) / total


def at_share(points, want):
    """The loads on the line between the two measured points around a share of the work."""
    prev = None
    for work, loads in points:
        if loads is None:
            prev = None
            continue
        if work >= want:
            if prev is None:
                return None
            w0, l0 = prev
            if work == w0:
                return loads
            return l0 + (loads - l0) * (want - w0) / (work - w0)
        prev = (work, loads)
    return None


entries = []
for path in a.runs:
    try:
        with open(path) as f:
            res = json.load(f)
    except (OSError, ValueError) as e:
        print("sin datos en %s (%s)" % (path, e))
        continue
    today = (res.get("today") or {}).get("search")
    for run in res.get("runs") or []:
        entries.append((os.path.basename(path), res, run, today))

if entries:
    res, today = entries[0][1], entries[0][3]
    t95, t99 = point(today, 0.95), point(today, 0.99)
    print("**%s: %s vectores, %s postings, %d queries. El índice de hoy, en la misma corrida: %s cargas a 0.95 y %s a 0.99.**" % (
        a.size, num(res.get("vectors"), 0), num(res.get("livePostings"), 0), res.get("queries", 0),
        num(t95["loads"]) if t95 else "–", num(t99["loads"]) if t99 else "–"))
    print()

dump = []

# 1. The curves, with the shares of the work and of the improvement.
print("##### %s: las curvas, punto a punto" % a.size)
print()
print("K* es un punto parcial, medido donde la corrida se cortó dentro de la etapa. La CPU es la de los cruces, acumulada desde el principio, por vector por conectar.")
print()
for fname, res, run, today in entries:
    cfg, n = run["config"], run["vectorsToConnect"]
    cps = run.get("checkpoints") or []
    ref = " (referencia, fuera de la puerta)" if cfg.get("reference") else ""
    print("**%s**%s: %s vectores por conectar; %s." % (name_of(cfg), ref, num(n, 0), ended(run)))
    print()
    if not cps:
        print("Sin ningún punto medido.")
        print()
        continue
    print("| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    work_last = cpu_ms(cps[-1], n)
    f95, f99 = point(cps[0]["search"], 0.95), point(cps[0]["search"], 0.99)
    l95, l99 = point(cps[-1]["search"], 0.95), point(cps[-1]["search"], 0.99)
    rows = []
    for cp in cps:
        p95, p99 = point(cp["search"], 0.95), point(cp["search"], 0.99)
        c = cpu_ms(cp, n)
        s95 = share(f95 and f95["loads"], l95 and l95["loads"], p95 and p95["loads"])
        s99 = share(f99 and f99["loads"], l99 and l99["loads"], p99 and p99["loads"])
        print("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            k_of(cp), num(c, 3), num(c + a.arrival_ms, 3), num(cp["cost"]["postingsLoaded"] / n, 2),
            num(p95["loads"]) if p95 else "no llega", pct(over(p95, point(today, 0.95))),
            num(p99["loads"]) if p99 else "no llega", pct(over(p99, point(today, 0.99))),
            num(100 * c / work_last, 0) + " %" if work_last else "–",
            num(s95, 0) + " %" if s95 is not None else "–", num(s99, 0) + " %" if s99 is not None else "–",
            dur(cp.get("crossSeconds", 0) + cp.get("planSeconds", 0))))
        rows.append({"k": k_of(cp), "cpuMs": c, "postings": cp["cost"]["postingsLoaded"] / n,
                     "loads95": p95 and p95["loads"], "loads99": p99 and p99["loads"],
                     "over95": over(p95, point(today, 0.95)), "over99": over(p99, point(today, 0.99))})
    print()
    dump.append({"size": a.size, "spec": run["spec"], "name": name_of(cfg), "vectors": n, "ended": ended(run),
                 "reference": bool(cfg.get("reference")), "points": rows})

# 2. The times.
print("##### %s: tiempo estimado en esta máquina" % a.size)
print()
print("La inserción va con %d llamadores a %s inserts por segundo (la llegada, %s ms de CPU, por %s). Cada tiempo de los cruces lleva delante la inserción. «a → b» es del punto medido anterior al primero que cumple; «<» es que ya cumple el primer punto medido; «>» es que la corrida acabó sin cumplirlo." % (
    a.callers, num(a.callers / (a.arrival_ms * a.ratio / 1e3), 0), num(a.arrival_ms, 2), num(a.ratio, 2)))
print()
print("| configuración | insertado | a un 20 % de hoy: K | 1 trabajador | 4 | 8 | a un 10 %: K | 1 | 4 | 8 | asentado (K = 256): 1 | 4 | 8 |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
bursts = {}
for fname, res, run, today in entries:
    cfg, n = run["config"], run["vectorsToConnect"]
    cps = run.get("checkpoints") or []
    ins = t_insert(n)
    bursts[n] = cfg["start"] != "z"
    cells = ["%s%s" % (name_of(cfg), " (referencia)" if cfg.get("reference") else ""), dur(ins)]
    for limit in (20, 10):
        hit = None
        for i, cp in enumerate(cps):
            if within(cp, today, limit):
                hit = i
                break
        if hit is None:
            last = cps[-1] if cps else None
            cells.append("no llega (hasta K = %s)" % k_of(last) if last else "–")
            for w in WORKERS:
                cells.append("> " + dur(ins + t_cross(last, n, w)) if last else "–")
        elif hit == 0:
            cells.append(k_of(cps[0]))
            for w in WORKERS:
                cells.append("< " + dur(ins + t_cross(cps[0], n, w)))
        else:
            cells.append("%s → %s" % (k_of(cps[hit - 1]), k_of(cps[hit])))
            for w in WORKERS:
                cells.append("%s → %s" % (dur(ins + t_cross(cps[hit - 1], n, w)), dur(ins + t_cross(cps[hit], n, w))))
    full = [cp for cp in cps if cp["stage"] == 256 and not cp.get("partial")]
    for w in WORKERS:
        if full:
            cells.append(dur(ins + t_cross(full[0], n, w)))
        elif cps:
            cells.append("> " + dur(ins + t_cross(cps[-1], n, w)) + " (K = %s)" % k_of(cps[-1]))
        else:
            cells.append("–")
    print("| " + " | ".join(cells) + " |")
print()
print("| al lado | vectores | HFresh, hasta el último insert | HFresh, hasta vaciar sus colas | el insert de hoy, %d llamadores |" % a.callers)
print("| --- | --- | --- | --- | --- |")
for n in sorted(bursts, reverse=True):
    rate = a.today_burst if bursts[n] and a.today_burst else a.today
    print("| %s | %s | %s | %s | %s |" % (
        "ráfaga" if bursts[n] else "desde cero", num(n, 0), dur(n / a.hfresh[0]), dur(n / a.hfresh[1]), dur(n / rate)))
print()

# 3. What a quarter and a half of the work buy.
print("##### %s: qué compra el primer cuarto y la primera mitad del trabajo" % a.size)
print()
print("Leído sobre la recta entre los dos puntos medidos que encierran esa fracción de la CPU de los cruces. La mejora es la bajada de las cargas del primer punto medido (K = 16) al último.")
print()
print("| configuración | trabajo total, ms por vector | cargas a 0.95: primer punto → último | con el 25 % | con el 50 % | cargas a 0.99: primer punto → último | con el 25 % | con el 50 % |")
print("| --- | --- | --- | --- | --- | --- | --- | --- |")
for fname, res, run, today in entries:
    cfg, n = run["config"], run["vectorsToConnect"]
    cps = run.get("checkpoints") or []
    if len(cps) < 2:
        continue
    total = cpu_ms(cps[-1], n)
    cells = ["%s%s" % (name_of(cfg), " (referencia)" if cfg.get("reference") else ""), num(total, 3)]
    for target in (0.95, 0.99):
        pts = []
        for cp in cps:
            p = point(cp["search"], target)
            pts.append((cpu_ms(cp, n) / total if total else 0, p and p["loads"]))
        first, last = pts[0][1], pts[-1][1]
        if first is None or last is None:
            cells += ["algún extremo no llega", "–", "–"]
            continue
        cells.append("%s → %s (%s)" % (num(first), num(last), pct(100 * (last / first - 1))))
        for want in (0.25, 0.50):
            here = at_share(pts, want)
            s = share(first, last, here)
            if first - last <= 0 or (first - last) / first < 0.02:
                cells.append("sin mejora que repartir")
            elif here is None:
                cells.append("antes del primer punto" if pts[0][0] >= want else "–")
            else:
                cells.append("%s cargas: el %s %% de la mejora" % (num(here), num(s, 0)))
    print("| " + " | ".join(cells) + " |")
print()

# 4. What every stage changes: the stop threshold.
print("##### %s: aristas que cambia cada etapa, por cada cien vectores de las parejas cruzadas" % a.size)
print()
print("Las parejas cuyo vecino cae en la banda de la etapa (del 17 al 32 en K = 32, y así), las de la semilla y las cercanas juntas; entre paréntesis, la parte de esos cruces que cambia alguna arista. Las parejas lejanas del bloque entero van aparte, en el barrido de G.")
print()
print("| configuración | K = 16 | 32 | 64 | 128 | 256 | primera etapa por debajo de 1 |")
print("| --- | --- | --- | --- | --- | --- | --- |")
for fname, res, run, today in entries:
    cfg = run["config"]
    cps = run.get("checkpoints") or []
    cells, below = ["%s%s" % (name_of(cfg), " (referencia)" if cfg.get("reference") else "")], None
    for k in STAGES:
        cp = [c for c in cps if c["stage"] == k]
        if not cp:
            cells.append("–")
            continue
        cp = cp[-1]
        edges = vectors = crossings = changed = 0
        for r in cp.get("pairsByRank") or []:
            if r["ranks"] != BAND[k]:
                continue
            edges += r["edgesChanged"]
            vectors += r["vectors"]
            crossings += r["crossings"]
            changed += r["crossingsThatChangedAnEdge"]
        if not vectors or not crossings:
            cells.append("–")
            continue
        per = 100 * edges / vectors
        if per < 1 and below is None:
            below = k
        cells.append("%s (%s %%)%s" % (num(per, 2), num(100 * changed / crossings, 0), "*" if cp.get("partial") else ""))
    cells.append("K = %d" % below if below else "ninguna de las medidas")
    print("| " + " | ".join(cells) + " |")
print()

if a.dump:
    with open(a.dump, "w") as f:
        json.dump(dump, f, indent=1)
