# The tables of the verdict of the variant by demand at 1M, from the points
# the reader dumps (demand.py --dump), in the report's Spanish.
# Usage: python3 -I -B demand-verdict-tables.py POINTS.json
import json
import sys

pts = json.load(open(sys.argv[1]))
runs = {r["run"]: r for r in pts if "run" in r}


def num(x, d=2):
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
        return "no llega"
    return ("+" if x >= 0 else "−") + num(abs(x), d) + " %"


def signed(x, d=4):
    if x is None or x != x:
        return "–"
    return ("+" if x >= 0 else "−") + num(abs(x), d)


SHORT = {
    "centroid:16": "A. por centroide, G = 16", "centroid:32": "A. por centroide, G = 32",
    "own:p95": "B. búsquedas propias, ef 20", "own:80": "B. búsquedas propias, ef 80",
    "own:160": "B. búsquedas propias, ef 160", "own:p95:old": "B. ef 20, regla vieja",
    "own:80:cover": "B. ef 80, solo los cubiertos", "own:p95:wide": "B. ef 20, regla ancha",
    "own:80:wide": "B. ef 80, regla ancha", "own:160:wide": "B. ef 160, regla ancha",
    "queries": "C. queries reales", "queries:wide": "C. queries reales, regla ancha",
    "both:p95": "D. queries y después ef 20", "both:80": "D. queries y después ef 80",
    "both:160": "D. queries y después ef 160", "concentrated": "E. concentradas", "synthetic": "F. sintético",
    "boot+own:p95": "B. arranque y ef 20", "boot+own:80": "B. arranque y ef 80", "boot+own:160": "B. arranque y ef 160",
    "boot+own:80:wide": "B. arranque y ef 80, regla ancha", "boot+queries": "C. arranque y queries reales",
}


def short(name):
    return SHORT.get(name.split(":", 1)[1], name)


def ended(r):
    e = r["ended"]
    if e.startswith("entera"):
        return "entera"
    if "estancamiento" in e:
        return "estancada"
    if "coste" in e:
        return "por coste"
    return e


def how(p):
    if p.get("rule") == "coverage":
        return "%s, %s, %s" % (num(p.get("healedCovered"), 0), num(p.get("healedExhausted"), 0), num(p.get("leftUncovered"), 0))
    if p.get("rule"):
        return "%s por la regla vieja" % num(p.get("healedOld"), 0)
    return "–"


def worst(points, key):
    xs = [p[key] for p in points if p[key] is not None]
    return max(xs) if xs else None


def at_cpu(points, ms):
    """The first measure at so much CPU or more; a run that ended before it,
    its end."""
    for p in points:
        if p["cpuMs"] is not None and p["cpuMs"] >= ms:
            return p, False
    return points[-1], True


for start in ("r5", "r10"):
    print("**Desde el %s %% reciente.**" % start[1:])
    print()
    print("| corrida | acabó | CPU de sanar al acabar, ms por reciente | 0.95 frente a hoy al acabar | 0.99 | lo peor durante el sanado, 0.95 y 0.99 | recall con ef 20 y con ef 160 frente a hoy, al acabar | sanados: por cobertura, agotados, sin cubrir | aristas frente a hoy | tocada |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for name, r in runs.items():
        if not name.startswith(start + ":"):
            continue
        ps = r["points"]
        e = ps[-1]
        print("| %s (`%s`) | %s | %s | %s | %s | %s y %s | %s y %s | %s | %s | %s |" % (
            short(name), name, ended(r), num(e["cpuMs"], 2), pct(e["over95"]), pct(e["over99"]),
            pct(worst(ps, "over95")), pct(worst(ps, "over99")), signed(e["d20"]), signed(e["d160"]), how(e),
            pct(e["edgesOver"]), "sí" if r["touched"] else "no"))
    print()

print("**Desde cero.** A 2 y a 4 ms, la primera medida con esa CPU o más; la que acabó antes, con lo que dejó al acabar (marcado).")
print()
print("| corrida | acabó | a 2 ms: 0.95 y 0.99 frente a hoy | a 4 ms | al acabar: CPU, ms por vector | 0.95 | 0.99 | recall con ef 20 y con ef 160 frente a hoy | aristas frente a hoy |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for name, r in runs.items():
    if not name.startswith("z:"):
        continue
    ps = r["points"]
    e = ps[-1]
    cells = []
    for ms in (2, 4):
        p, done = at_cpu(ps, ms)
        cells.append("%s y %s%s" % (pct(p["over95"]), pct(p["over99"]), " (acabó en %s ms)" % num(e["cpuMs"], 2) if done else ""))
    print("| %s (`%s`) | %s | %s | %s | %s | %s | %s | %s y %s | %s |" % (
        short(name), name, ended(r), cells[0], cells[1], num(e["cpuMs"], 2), pct(e["over95"]), pct(e["over99"]),
        signed(e["d20"]), signed(e["d160"]), pct(e["edgesOver"])))
print()

print("**Automejora** (C, E y F): tras 1 000 queries, tras 9 000 (una vuelta al juego de sanar; el concentrado se repite cada 476, y el sintético, de 20 000, se lee a 10 000), y al acabar.")
print()
print("| corrida | tras 1 000: sanados, 0.95 y 0.99 frente a hoy | tras 9 000 (el sintético, 10 000): sanados, 0.95 y 0.99 | disparan en el último tramo | al acabar: sanados, 0.95, 0.99, CPU de sanar |")
print("| --- | --- | --- | --- | --- |")
for name, r in runs.items():
    kind = name.split(":", 1)[1]
    if not any(kind.startswith(x) or kind.endswith(x) for x in ("queries", "concentrated", "synthetic")):
        continue
    ps = r["points"]
    lap = 10000 if kind == "synthetic" else 9000

    def at_q(q):
        for p in ps:
            if p["queries"] == q:
                return p
        return None
    p1, pl, e = at_q(1000), at_q(lap), ps[-1]

    def cell(p):
        if p is None:
            return "–"
        return "%s %%, %s, %s" % (num(100 * p["shareHealed"], 1), pct(p["over95"]), pct(p["over99"]))
    trig = "%s de %s" % (num(pl["triggeredSince"], 0), num(pl["queriesSince"], 0)) if pl and pl["queriesSince"] else "–"
    print("| %s (`%s`) | %s | %s | %s | %s, %s ms |" % (short(name), name, cell(p1), cell(pl), trig, cell(e), num(e["cpuMs"], 2)))
print()
