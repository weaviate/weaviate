"""The four measures of a fix of the diagnosis, run against its before.

    python3 -I -B fixmetrics.py <run dir> [<run dir> ...]

A run dir is one of quality300k.sh (q300k/<label>), with result.json,
ps.txt (the epoch, %CPU, cumulative CPU time, RSS every 10 s) and grow.log.
For each run it prints (amendment 4 of the diagnosis, the user's order):

  - the CPU a vector of the last tenth of the prefix: the CPU of the process
    from the arrival of 90 % of the vectors to the last one, by ps.txt
    interpolated at the instants grow.log gives for them, over those vectors;
  - the cores used: that CPU over that wall, and over the whole run;
  - the wait for p.mu of the workers: waitReadLock + waitWriteLock (the
    split of the wall time, PE_HEAL_TIMING), as a share of workers x wall,
    and waitWriteMu and waitFlushWriteMu apart;
  - the share of the time with the brake at its cap (*mine*): the time the
    callers waited for it, over callers x wall. A caller waits only when the
    backlog is at B.
Also inserts a second, CPU a vector of the whole run and the loads at 0.95
and 0.99 after settling, when the points ran.
"""

import datetime
import json
import os
import re
import sys


def interp(pts, x):
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if x0 <= x <= x1:
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0) if x1 != x0 else y0
    return None


def cpu_seconds(t):
    sec = 0.0
    for part in t.split(":"):
        sec = sec * 60 + float(part)
    return sec


def run(path):
    d = json.load(open(os.path.join(path, "result.json")))
    ps = []
    for line in open(os.path.join(path, "ps.txt")):
        f = line.split()
        if len(f) >= 3:
            ps.append((int(f[0]), cpu_seconds(f[2])))
    total = int(d.get("vectors") or 300000)
    # the instants of the progress lines, on the day of the run
    day = datetime.datetime.fromtimestamp(ps[0][0]).date()
    prog = []
    for line in open(os.path.join(path, "grow.log")):
        m = re.search(r": (\d\d):(\d\d):(\d\d) (\d+) of (\d+) in", line)
        if m:
            h, mi, s, n, of = map(int, m.groups())
            t = datetime.datetime(day.year, day.month, day.day, h, mi, s).timestamp()
            # A run that crosses midnight: its lines after 00:00 are of the
            # next day.
            while t < ps[0][0] - 3600 or (prog and t < prog[-1][1] - 3600):
                t += 86400
            prog.append((n, t))
            total = of
    end_t, end_cpu = ps[-1]
    prog.append((total, end_t))
    a = int(0.9 * total)
    ta = interp(prog, a)
    out = {"run": os.path.basename(path.rstrip("/"))}
    if ta is not None:
        ca = interp(ps, ta)
        out["cpu_ms_last_tenth"] = 1000 * (end_cpu - ca) / (total - a)
        out["cores_last_tenth"] = (end_cpu - ca) / (end_t - ta)
    out["cores_run"] = end_cpu / (end_t - ps[0][0])
    out["cpu_ms_run"] = d.get("cpuMsPerVector")
    out["inserts_s"] = d.get("insertsPerSecond")
    h = d.get("healCounts") or {}
    w = h.get("workers") or {}
    t = w.get("timing") or {}
    wall = (t.get("workerWallNs") or 0) / 1e9
    secs = {k: v / 1e9 for k, v in ((t.get("byWorkers") or {}).get("ns") or {}).items()}
    if wall:
        out["wait_pmu_share"] = (secs.get("waitReadLock", 0) + secs.get("waitWriteLock", 0)) / wall
        out["wait_writemu_share"] = (secs.get("waitWriteMu", 0) + secs.get("waitFlushWriteMu", 0)) / wall
        out["wait_pickmu_share"] = secs.get("waitPickMu", 0) / wall
    # The work of the healing a recent vector settled: postings loaded a
    # vector (by seeds and completions), and recent vectors crossed a seed
    # block (the recent vectors that ranked in the seed blocks applied,
    # over those blocks).
    settled = h.get("settledVectors") or 0
    if settled:
        out["posting_loads_vector"] = (h.get("postingsLoaded") or 0) / settled
    seed_blocks = h.get("centroidBlocks") or 0
    if seed_blocks:
        out["recents_seed_block"] = (h.get("seedRankedApplied") or h.get("seedRanked") or 0) / seed_blocks
    callers = d.get("callers") or 8
    settled = d.get("settledSeconds") or d.get("insertSeconds")
    if settled and h.get("brakeWaitNs") is not None:
        out["brake_at_cap_share"] = h["brakeWaitNs"] / 1e9 / (callers * settled)
    # the points
    pts = os.path.join(path, "points.log")
    if os.path.exists(pts):
        for line in open(pts):
            m = re.search(r"recall (0\.9[59]): ef (\d+), recall ([\d.]+), ([\d.]+) loads", line)
            if m:
                out[f"loads_{m.group(1)}"] = float(m.group(4))
    return out


rows = [run(p) for p in sys.argv[1:]]
keys = ["cpu_ms_last_tenth", "cores_last_tenth", "cores_run", "cpu_ms_run", "inserts_s", "wait_pmu_share",
        "wait_writemu_share", "wait_pickmu_share", "brake_at_cap_share", "posting_loads_vector", "recents_seed_block",
        "loads_0.95", "loads_0.99"]
print("| measure | " + " | ".join(r["run"] for r in rows) + " |")
print("|---|" + "---|" * len(rows))
for k in keys:
    cells = []
    for r in rows:
        v = r.get(k)
        cells.append("-" if v is None else (f"{100 * v:.1f} %" if k.endswith("share") else f"{v:.2f}"))
    print(f"| {k} | " + " | ".join(cells) + " |")
