#!/bin/bash
# time-pkg-ci.sh <tree> <label>
# The posting-edge package of a tree, alone, with the options of the unit job
# of the CI (test/run.sh, run_unit_tests: go test -race -coverprofile
# -covermode=atomic -count 1), as a time measure: it waits until no compile and
# no test is in flight and no timed session has its marker up (step1/quiet.sh),
# puts up the marker of a timed session, compiles first (not timed), runs the
# package once with -json, takes the marker down, and prints the seconds of
# the package (what go test prints after "ok", the number the CI prints) and
# the tests that took the longest. Every 10 s it counts the go builds and
# tests of somebody else that run next to it: any makes the measure doubtful,
# and it says so.
#   ciwork/<label>.json   the events of go test -json
#   ciwork/<label>.txt    the summary printed
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
OUT=$S/ciwork
TREE=$1
LABEL=$2
PKG=./adapters/repos/db/vector/postingedge/
bash $S/step1/quiet.sh > /dev/null
if [ -e "$S/timed-session.lock" ]; then
  echo "NOT RUN: the marker of a timed session is up"
  exit 1
fi
echo "the posting-edge package of $LABEL with the options of the CI (ciwork/time-pkg-ci.sh), since $(date '+%Y-%m-%d %H:%M:%S')" > "$S/timed-session.lock"
trap 'rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock' EXIT
cd "$TREE" || exit 1
commit=$(git rev-parse --short=10 HEAD)
dirty=$(git status --short | grep -v '^??' | wc -l | tr -d ' ')
# The compile, which the number of the CI does not count.
go test -race -coverprofile="$OUT/$LABEL-cover.txt" -covermode=atomic -count 1 -run 'ZZZ_NO_TEST_HAS_THIS_NAME' $PKG > "$OUT/$LABEL-compile.out" 2>&1
: > "$OUT/$LABEL-others.txt"
(
  while true; do
    pgrep -fl 'go-build|go test|golangci-lint' | grep -v '/b001/exe/' | grep -v "postingedge.test" | grep -v "coverprofile=$OUT/$LABEL-cover.txt" | cut -c 1-120 >> "$OUT/$LABEL-others.txt"
    sleep 10
  done
) &
watcher=$!
began=$(date '+%H:%M:%S')
go test -race -coverprofile="$OUT/$LABEL-cover.txt" -covermode=atomic -count 1 -json $PKG > "$OUT/$LABEL.json" 2> "$OUT/$LABEL.err"
status=$?
ended=$(date '+%H:%M:%S')
kill $watcher 2> /dev/null
python3 -I -B - "$OUT/$LABEL.json" "$LABEL" "$commit" "$dirty" "$began" "$ended" "$status" "$OUT/$LABEL-others.txt" <<'PY' | tee "$OUT/$LABEL.txt"
import json, sys
path, label, commit, dirty, began, ended, status, others = sys.argv[1:9]
tests = {}
pkg = None
failed = []
for line in open(path, encoding='utf-8', errors='replace'):
    try:
        e = json.loads(line)
    except ValueError:
        continue
    a = e.get('Action')
    if a in ('pass', 'fail', 'skip'):
        if 'Test' in e:
            tests[e['Test']] = (e.get('Elapsed', 0.0), a)
            if a == 'fail':
                failed.append(e['Test'])
        else:
            pkg = (e.get('Elapsed', 0.0), a)
n_others = sum(1 for l in open(others) if l.strip())
print('%s at %s (%s files changed and not committed), from %s to %s, go test exit %s' % (label, commit, dirty, began, ended, status))
print('THE PACKAGE: %s, %.1f s' % (pkg[1] if pkg else 'no result', pkg[0] if pkg else -1))
print('builds, tests or linters of somebody else seen next to it: %d lines%s' % (n_others, '' if n_others == 0 else '  <-- THE MEASURE IS DOUBTFUL'))
if failed:
    print('FAILED: ' + ', '.join(failed[:20]))
top = sorted(((v[0], k) for k, v in tests.items() if '/' not in k), reverse=True)
print('top-level tests: %d, their seconds add up to %.1f (they overlap where they run in parallel)' % (len(top), sum(t for t, _ in top)))
for t, k in top[:60]:
    print('  %8.2f  %s' % (t, k))
PY
exit $status
