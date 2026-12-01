"""The tables of the verdict of the four arms crossing by code (bench-report.md,
"Sanado por bloques, cruzar por código: los cuatro brazos"), each against its
exact arm of chain b of the 30th at 14:42.

Usage: python3 -I -B codearms-verdict.py <codearms.json> <codearms-points.json>
                                         <part2-b.json> <part2-b-points.json>
"""
import json
import sys

code_json, code_points, b_json, b_points = sys.argv[1:5]

PAIRS = [
    ("la regla del lote al 100 %", "0.5:hoy:16:batch=100",
     "0.5:hoy:16:batch=100:code32", "0.5:hoy:16:batch=100:code16"),
    ("votos con umbral 0 y completar", "0:hoy:16:votes:complete=16/1",
     "0:hoy:16:votes:complete=16/1:code32", "0:hoy:16:votes:complete=16/1:code16"),
]


def num(x, d=2):
    if x is None:
        return "–"
    s = f"{abs(x):,.{d}f}".replace(",", " ")
    return ("−" if x < 0 and round(abs(x), d) != 0 else "") + s


def signed(x, d=4):
    if x is None:
        return "–"
    if round(x, d) == 0:
        return f"{0:+.{d}f}"
    return ("+" if x > 0 else "−") + f"{abs(x):.{d}f}"


def pct(x, d=1):
    if x is None:
        return "–"
    if round(x, d) == 0:
        return f"+{0:.{d}f} %"
    return ("+" if x > 0 else "−") + f"{abs(x):.{d}f} %"


def by_arm(path):
    return {x["arm"]: x for x in json.load(open(path))}


def runs_by_arm(path):
    return {a["arm"]: a for a in json.load(open(path))["arms"]}


points = {**by_arm(b_points), **by_arm(code_points)}
runs = {**runs_by_arm(b_json), **runs_by_arm(code_json)}


def healed(arm):
    return [p for p in points[arm]["points"] if p["phase"] == "healed"]


def at(arm, label):
    for p in healed(arm):
        if p["label"] == label:
            return p
    return None


def full(arm):
    """Cumulative at the last healed measure, a vector arrived, as part2.py
    full_cost: CPU (with the votes used and the centroid graph), rows with no
    cache and with the cache of a seed's pass."""
    vote = graph = rows_nc = rows_c = 0.0
    last = None
    for r in healed(arm):
        vote += r.get("voteUsedCpu", 0)
        graph += r.get("graphCpu", 0)
        rows_nc += r.get("voteRowsNoCache", 0)
        rows_c += r.get("voteRowsCache", 0)
        last = r
    n = last["arrived"]
    loads = last["loadsSoFar"]
    return {
        "cpu": last["cpuMsSoFar"], "cpuFull": last["cpuMsSoFar"] + 1e3 * (vote + graph) / n,
        "loads": loads, "rowsNoCache": 2 * loads + rows_nc / n, "rowsCache": 2 * loads + rows_c / n,
    }


def work(arm):
    """Sums of the work of the healed measures, a vector arrived."""
    t = {}
    for c in runs[arm]["checkpoints"]:
        w = c.get("work")
        if not w or c["phase"] != "healed":
            continue
        for k in ("vectors", "exactVectorsUsed", "completionExactDistances", "codeSettleReads",
                  "codeInverseReads", "codeSettleCpuSeconds", "completionCpuSeconds", "crossCpuUserSeconds",
                  "crossCpuSystemSeconds", "entriesEntered", "codeDistances"):
            t[k] = t.get(k, 0) + (w.get(k) or 0)
    n = t.pop("vectors")
    return {k: v / n for k, v in t.items()}


def reads(arm):
    f, w = full(arm), work(arm)
    cross = w["exactVectorsUsed"] + w["codeSettleReads"] + w["codeInverseReads"]
    comp = w["completionExactDistances"]
    return {
        "rowsRouting": f["rowsNoCache"], "rowsRoutingCache": f["rowsCache"],
        "rowsNone": f["rowsNoCache"] + f["loads"], "rowsNoneCache": f["rowsCache"] + f["loads"],
        "settle": w["codeSettleReads"], "inverse": w["codeInverseReads"], "crossExact": w["exactVectorsUsed"],
        "cross": cross, "completion": comp,
        "routing": f["rowsNoCache"] + cross + comp, "routingCache": f["rowsCache"] + cross + comp,
        "none": f["rowsNoCache"] + f["loads"] + cross + comp, "noneCache": f["rowsCache"] + f["loads"] + cross + comp,
    }


ROUNDS = ["r%d" % i for i in range(1, 21)]


def mean(arm, key, labels=ROUNDS):
    xs = [at(arm, lb)[key] for lb in labels]
    return sum(xs) / len(xs)


out = []
w = out.append

# Summary, one row an arm.
w("| brazo | veredicto | CPU por vector llegado, ms | frente a su exacto | CPU completa, ms | cargas a 0.95, media de las rondas | frente a hoy | frente a su exacto | a 0.99 | frente a hoy | frente a su exacto | recall con ef 20, media de las rondas, frente a hoy | ef 160 | pérdida en un recambio, ef 20 | ef 160 |")
w("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for title, exact, ii, i in PAIRS:
    fe = full(exact)
    for arm, tag in ((exact, "exacto, cadena b"), (ii, "forma (ii), 32 por código"), (i, "forma (i), 16 por código")):
        v = points[arm]["verdict"]
        f = full(arm)
        l95, l99 = mean(arm, "loads95"), mean(arm, "loads99")
        e95, e99 = mean(exact, "loads95"), mean(exact, "loads99")
        same = arm == exact
        w("| %s, %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            title, tag, v["verdict"], num(f["cpu"], 3), "–" if same else pct(100 * (f["cpu"] / fe["cpu"] - 1)),
            num(f["cpuFull"], 3), num(l95), pct(mean(arm, "over95")), "–" if same else pct(100 * (l95 / e95 - 1)),
            num(l99), pct(mean(arm, "over99")), "–" if same else pct(100 * (l99 / e99 - 1)),
            signed(mean(arm, "d20")), signed(mean(arm, "d160")), signed(v["loss20"]), signed(v["loss160"])))
w("")

# Reads one by one, a vector arrived.
w("| lecturas uno a uno, por vector llegado | " + " | ".join(
    "%s: %s" % (title, tag) for title, *_ in PAIRS for tag in ("exacto", "(ii)", "(i)")) + " |")
w("| --- |" + " --- |" * 6)
rs = [reads(arm) for _, exact, ii, i in PAIRS for arm in (exact, ii, i)]
rows = [
    ("filas de posting, `routing`", lambda r: "%s (%s)" % (num(r["rowsRouting"], 1), num(r["rowsRoutingCache"], 1))),
    ("filas de posting, `none`", lambda r: "%s (%s)" % (num(r["rowsNone"], 1), num(r["rowsNoneCache"], 1))),
    ("vectores exactos de los cruces", lambda r: num(r["crossExact"], 1)),
    ("al asentarse, el depósito", lambda r: num(r["settle"], 1)),
    ("entradas inversas que se quedan", lambda r: num(r["inverse"], 1)),
    ("de las completaciones", lambda r: num(r["completion"], 1)),
    ("**total en `routing`**", lambda r: "**%s** (%s)" % (num(r["routing"], 1), num(r["routingCache"], 1))),
    ("total en `none`", lambda r: "%s (%s)" % (num(r["none"], 1), num(r["noneCache"], 1))),
]
for name, fn in rows:
    w("| %s | %s |" % (name, " | ".join(fn(r) for r in rs)))
w("")
for (title, exact, ii, i) in PAIRS:
    for arm in (ii, i):
        r, e = reads(arm), reads(exact)
        w("- %s: %s lecturas en `routing` frente a %s (%s)" % (
            arm, num(r["routing"], 1), num(e["routing"], 1), pct(100 * (r["routing"] / e["routing"] - 1))))
w("")

# CPU parts.
w("| CPU, ms por vector llegado, acumulada | " + " | ".join(
    "%s: %s" % (title, tag) for title, *_ in PAIRS for tag in ("exacto", "(ii)", "(i)")) + " |")
w("| --- |" + " --- |" * 6)
ws = [work(arm) for _, exact, ii, i in PAIRS for arm in (exact, ii, i)]
fs = [full(arm) for _, exact, ii, i in PAIRS for arm in (exact, ii, i)]
w("| los cruces | %s |" % " | ".join(num(1e3 * (x["crossCpuUserSeconds"] + x["crossCpuSystemSeconds"]), 3) for x in ws))
w("| leer el depósito al asentarse | %s |" % " | ".join(num(1e3 * x["codeSettleCpuSeconds"], 3) for x in ws))
w("| completar | %s |" % " | ".join(num(1e3 * x["completionCpuSeconds"], 3) for x in ws))
w("| entradas por vector llegado | %s |" % " | ".join(num(x["entriesEntered"], 1) for x in ws))
w("| distancias por código | %s |" % " | ".join(num(x["codeDistances"], 0) for x in ws))
w("| **CPU acumulada, la del coste** | %s |" % " | ".join("**%s**" % num(x["cpu"], 3) for x in fs))
w("")

# Round by round, a table a pair.
for title, exact, ii, i in PAIRS:
    w("**%s, medida a medida** (las sanadas; frente al índice de hoy de la misma corrida)." % title[0].upper() + title[1:] if False else
      "**%s: cada medida sanada, frente al índice de hoy de su corrida.**" % title)
    w("")
    w("| medida | 0.95: exacto | (ii) | (i) | 0.99: exacto | (ii) | (i) | recall con ef 20: exacto | (ii) | (i) | ef 160: exacto | (ii) | (i) |")
    w("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for lb in ["b%d" % k for k in range(1, 11)] + ROUNDS:
        ps = [at(arm, lb) for arm in (exact, ii, i)]
        w("| %s | %s | %s | %s | %s |" % (
            lb, " | ".join(pct(p["over95"]) for p in ps), " | ".join(pct(p["over99"]) for p in ps),
            " | ".join(signed(p["d20"]) for p in ps), " | ".join(signed(p["d160"]) for p in ps)))
    w("| media de r1–r20 | %s | %s | %s | %s |" % (
        " | ".join(pct(mean(a_, "over95")) for a_ in (exact, ii, i)),
        " | ".join(pct(mean(a_, "over99")) for a_ in (exact, ii, i)),
        " | ".join(signed(mean(a_, "d20")) for a_ in (exact, ii, i)),
        " | ".join(signed(mean(a_, "d160")) for a_ in (exact, ii, i))))
    w("")

# The rule of part 2: pairs of consecutive healed measures outside.
for title, exact, ii, i in PAIRS:
    for arm in (exact, ii, i):
        ps = [at(arm, lb) for lb in ["b10"] + ROUNDS]
        m95 = max(p["over95"] for p in ps)
        m99 = max(p["over99"] for p in ps)
        w("- %s: peor medida sanada desde b10, %s a 0.95 y %s a 0.99; verdict %s, outside %s; seconds %.0f" % (
            arm, pct(m95), pct(m99), points[arm]["verdict"]["verdict"], points[arm]["verdict"]["outside"],
            runs[arm]["seconds"]))

print("\n".join(out))
