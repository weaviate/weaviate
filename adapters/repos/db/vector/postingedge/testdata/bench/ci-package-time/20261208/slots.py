"""Seconds each top-level test of a `go test -json` run spent running, summed
over its subtests: what it holds of the parallel slots of the package.

Run:  python3 -I -B slots.py <run.json> [how many to print] [depth]

A test counts as running between its run or cont event and its pause or its
end, while none of its subtests is unfinished: the time of a parent goes to
whichever subtest runs, and a parent that only waits for its subtests counts
for nothing. With depth 2 the rows are the first level of subtests.
"""

import json
import sys
from datetime import datetime


def stamp(text):
    # Go prints nanoseconds; fromisoformat takes microseconds.
    head, _, tail = text.partition(".")
    frac = ""
    zone = ""
    for i, ch in enumerate(tail):
        if not ch.isdigit():
            frac, zone = tail[:i], tail[i:]
            break
    else:
        frac = tail
    if not tail:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    zone = zone.replace("Z", "+00:00")
    return datetime.fromisoformat("%s.%s%s" % (head, (frac + "000000")[:6], zone))


def main():
    path = sys.argv[1]
    top = int(sys.argv[2]) if len(sys.argv) > 2 else 45
    depth = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    running = set()
    unfinished = {}
    spent = {}
    last = None
    package_elapsed = None
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line.startswith("{"):
                continue
            ev = json.loads(line)
            action, name = ev.get("Action"), ev.get("Test")
            if name is None:
                if action in ("pass", "fail") and "Elapsed" in ev:
                    package_elapsed = ev["Elapsed"]
                continue
            if action not in ("run", "pause", "cont", "pass", "fail", "skip"):
                continue
            now = stamp(ev["Time"])
            if last is not None:
                dt = (now - last).total_seconds()
                if dt > 0:
                    for test in running:
                        if not unfinished.get(test):
                            spent[test] = spent.get(test, 0.0) + dt
            last = now
            parent = name.rpartition("/")[0]
            if action == "run":
                running.add(name)
                if parent:
                    unfinished[parent] = unfinished.get(parent, 0) + 1
            elif action == "cont":
                running.add(name)
            elif action == "pause":
                running.discard(name)
            else:
                running.discard(name)
                if parent:
                    unfinished[parent] = unfinished.get(parent, 0) - 1
    rows = {}
    for test, seconds in spent.items():
        key = "/".join(test.split("/")[:depth])
        rows[key] = rows.get(key, 0.0) + seconds
    total = sum(rows.values())
    print("package: %s s; slot-seconds in all: %.0f; tests: %d" % (package_elapsed, total, len(rows)))
    ranked = sorted(rows.items(), key=lambda kv: -kv[1])
    acc = 0.0
    for name, seconds in ranked[:top]:
        acc += seconds
        print("%7.1f  %6.1f%%  %s" % (seconds, 100 * acc / total, name))


main()
