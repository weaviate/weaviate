#!/bin/bash
# The package of posting-edge with the flags of the CI job `unit tests
# (adapters)` (test/run.sh: go test -race -coverprofile=... -covermode=atomic
# -count 1), alone on the machine, the time of every test kept (go test -json):
#   asis      the branch none-direct as it is (76bd86459e)
#   parallel  the same commit with t.Parallel() in its 21 sequential tests
#             (the worktree citime, uncommitted)
#   parallel-nocover  the second without the coverage, to set next to the
#             346.3 s of the verification of the night (no coverage)
# The limit of a package is raised to 30 minutes: what is measured is the
# time, and the CI's limit is 10.
#
#   bash citime-run.sh
#
# It compiles and it is a timed measure: not next to another run.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
busy=$(bash "$S/timed-check.sh")
if [ -n "$busy" ]; then
  echo "NOT RUN: $busy"
  exit 1
fi
OUT=$S/citime-out
mkdir -p "$OUT"
PKG=./adapters/repos/db/vector/postingedge/
run() {
  label=$1 tree=$2
  shift 2
  cd "$tree" || exit 1
  {
    echo "== $label $(date '+%Y-%m-%d %H:%M:%S') $(git log --oneline -1 | cut -c1-60)"
    git status --short | wc -l | tr -d ' '
  } >> "$OUT/summary.txt"
  go test -trimpath -race "$@" -count 1 -timeout 30m -json $PKG > "$OUT/$label.json" 2> "$OUT/$label.err"
  echo "$label: exit $? $(date '+%H:%M:%S')" >> "$OUT/summary.txt"
  python3 -I -B - "$OUT/$label.json" << 'PY' >> "$OUT/summary.txt"
import json, sys
elapsed, paused, tests, fails, pkg = {}, set(), 0, [], ""
for line in open(sys.argv[1]):
    try:
        e = json.loads(line)
    except ValueError:
        continue
    test, action = e.get("Test"), e.get("Action")
    if test is None and action in ("pass", "fail"):
        pkg = "%s %.1f s" % (action, e.get("Elapsed", 0))
    if test is None or "/" in test:
        continue
    if action == "pause":
        paused.add(test)
    if action in ("pass", "fail", "skip"):
        tests += 1
        elapsed[test] = e.get("Elapsed", 0)
        if action == "fail":
            fails.append(test)
seq = {t: s for t, s in elapsed.items() if t not in paused}
par = {t: s for t, s in elapsed.items() if t in paused}
print("  the package: %s; %d tests, failed: %s" % (pkg, tests, ", ".join(fails) or "none"))
print("  not parallel: %d tests, %.1f s; parallel: %d tests, the longest %.1f s, their sum %.1f s"
      % (len(seq), sum(seq.values()), len(par), max(par.values() or [0]), sum(par.values())))
for t, s in sorted(elapsed.items(), key=lambda kv: -kv[1])[:8]:
    print("    %-60s %6.1f s %s" % (t, s, "" if t in paused else "(not parallel)"))
PY
}
run asis /Users/abdel/Documents/Projects/hnsw+pq/wt-posting-edge-none-direct -coverprofile="$OUT/asis-cover.txt" -covermode=atomic
run parallel "$S/citime" -coverprofile="$OUT/parallel-cover.txt" -covermode=atomic
run parallel-nocover "$S/citime"
echo "== done $(date '+%H:%M:%S')" >> "$OUT/summary.txt"
