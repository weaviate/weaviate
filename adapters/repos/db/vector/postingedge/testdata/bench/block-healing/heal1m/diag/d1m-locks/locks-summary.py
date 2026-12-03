"""The phone summary of the per-posting locks run against today's diagnosis.

    python3 -I -B locks-summary.py <run dir> <diagnosis dir> <night heal dir>

Settled time against the limit of 1.5 x HFresh (322.7 s) and the user's cut
rule (under 1 000 s); inserts a second; CPU a vector; cores; the waits for
p.mu (read and write lock of the workers' split) and for the stripes; and
the quality of the points step (loads at 0.95 and 0.99, recall at ef 160),
against the night's, as the diagnosis has no points step.
"""

import json
import os
import re
import sys

LIMIT, CUT = 322.7, 1000.0


def load(path):
    d = json.load(open(os.path.join(path, "result.json")))
    rep = open(os.path.join(path, "report.txt")).read() if os.path.exists(os.path.join(path, "report.txt")) else ""
    out = {
        "settled": d.get("settledSeconds") or d.get("insertSeconds"),
        "inserts": d.get("insertsPerSecond"),
        "cpu": d.get("cpuMsPerVector"),
    }
    m = re.search(r"CPU start->settled [\d.]+ s over [\d.]+ s = ([\d.]+) cores", rep)
    out["cores"] = float(m.group(1)) if m else None
    t = ((d.get("healCounts") or {}).get("workers") or {}).get("timing") or {}
    wall = (t.get("workerWallNs") or 0) / 1e9
    ns = (t.get("byWorkers") or {}).get("ns") or {}
    if wall:
        out["pmu"] = (ns.get("waitReadLock", 0) + ns.get("waitWriteLock", 0)) / 1e9 / wall
        out["read"] = ns.get("waitReadLock", 0) / 1e9 / wall
        out["stripes"] = ns.get("waitPostingLocks", 0) / 1e9 / wall
        out["healmu"] = ns.get("waitHealMu", 0) / 1e9 / wall
    return out


def points(path):
    out = {}
    p = os.path.join(path, "points.log")
    if not os.path.exists(p):
        return out
    for line in open(p):
        m = re.search(r"recall (0\.9[59]): ef (\d+), recall ([\d.]+), ([\d.]+) loads", line)
        if m:
            out["loads_" + m.group(1)] = float(m.group(4))
            out["ef_" + m.group(1)] = int(m.group(2))
        m = re.search(r"ef 160: recall ([\d.]+)", line)
        if m:
            out["recall160"] = float(m.group(1))
    return out


run, diag, night = (load(p) for p in sys.argv[1:4])
qr, qn = points(sys.argv[1]), points(sys.argv[3])


def f(v, fmt):
    return "-" if v is None else format(v, fmt)


def pct(v):
    return "-" if v is None else f"{100 * v:.1f} %"


rows = [
    ("asentado, s", f(run["settled"], ".0f"), f(diag["settled"], ".0f")),
    ("  veces el límite de 322.7 s", f(run["settled"] and run["settled"] / LIMIT, ".2f"),
     f(diag["settled"] and diag["settled"] / LIMIT, ".2f")),
    ("inserts/s", f(run["inserts"], ".1f"), f(diag["inserts"], ".1f")),
    ("CPU por vector, ms", f(run["cpu"], ".2f"), f(diag["cpu"], ".2f")),
    ("núcleos", f(run["cores"], ".2f"), f(diag["cores"], ".2f")),
    ("espera de p.mu", pct(run.get("pmu")), pct(diag.get("pmu"))),
    ("  de ella, la lectura", pct(run.get("read")), pct(diag.get("read"))),
    ("espera por franjas", pct(run.get("stripes")), pct(diag.get("stripes"))),
    ("espera del cerrojo del sanado", pct(run.get("healmu")), pct(diag.get("healmu"))),
]
print("| 1M | cerrojos | diagnóstico de hoy |")
print("|---|---:|---:|")
for r in rows:
    print(f"| {r[0]} | {r[1]} | {r[2]} |")
print()
print("| calidad | cerrojos | noche (el diagnóstico no la mide) |")
print("|---|---:|---:|")
for k, name in [("loads_0.95", "cargas a 0.95"), ("loads_0.99", "cargas a 0.99"), ("recall160", "recall a ef 160")]:
    print(f"| {name} | {f(qr.get(k), '.4f' if k == 'recall160' else '.2f')} | "
          f"{f(qn.get(k), '.4f' if k == 'recall160' else '.2f')} |")
print()
s = run["settled"]
print("Regla de corte (asentado < 1 000 s): " + ("-" if s is None else ("se cumple" if s < CUT else "no se cumple")) +
      ("" if s is None else f", {s:.0f} s."))
