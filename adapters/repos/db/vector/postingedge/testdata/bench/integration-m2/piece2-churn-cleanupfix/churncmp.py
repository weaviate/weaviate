import json, sys, math

def stages(path):
    d = json.load(open(path))
    out = {}
    for s in d["stages"]:
        out[s["name"]] = [(p["ef"], p["recall"], p["loads"]) for p in s["points"]]
    return out

def loads_at(points, target):
    pts = sorted(points)
    for (e0, r0, l0), (e1, r1, l1) in zip(pts, pts[1:]):
        if r0 <= target <= r1:
            f = (target - r0) / (r1 - r0) if r1 != r0 else 0
            return l0 + f * (l1 - l0)
    return None

for path in sys.argv[1:]:
    st = stages(path)
    names = list(st)
    ch = st[[n for n in names if n.startswith("churned") and "opened" not in n][0]]
    ref = st[[n for n in names if n.startswith("reference")][0]]
    diffs = [(c[0], c[1] - r[1]) for c, r in zip(ch, ref)]
    worst = min(diffs, key=lambda x: x[1])
    print(path.split("/")[-1] if "/" in path else path)
    print("  recall churned - reference by ef:", " ".join(f"{e}:{d:+.4f}" for e, d in diffs))
    print(f"  worst {worst[1]:+.4f} at ef {worst[0]}")
    for t in (0.95, 0.99):
        lc, lr = loads_at(ch, t), loads_at(ref, t)
        print(f"  loads at {t}: churned {lc:.2f} reference {lr:.2f} -> {100*(lc/lr-1):+.1f} %")
