#!/bin/bash
# buildmem-cand.sh with the harness copy of memedges-diag/harness-step2: that
# of harness-cand with the two switches of the step 2 of the windows read by
# expConfigure (lateConfigure) and left in the result by expRecord (lateRecord),
# for a tree that has bench_late_test.go. What follows is of buildmem-cand.sh.
# buildmem-exp.sh with the harness copy of memedges-diag/harness-cand (that of
# the experiments with the settings of the candidate branch,
# feat/posting-edge-edgelog: the plan of an insert reads the vectors of the
# neighbors it chose, and the search of an insert and the queries have each
# their limit of sources), for the binary of the 10M run and of the 1M
# sessions that follow the order of 6 December.
# Builds the harness of the in-memory edges prototype over a tree, as
# heal1m/diag/buildfix.sh builds the fixes of the diagnosis: every test file of
# memedges-diag/harness/postingedge laid over the package by an overlay,
# -trimpath, the postingedgebench tag, and the md5 of every harness file next
# to the binary. The same gate first: nothing is built while a timed session
# runs or waits.
#
#   bash buildmem-cand.sh <tree> <name>  # memedges-diag/postingedge-mem-<name>.test
#   BUILD_RACE=1 bash buildmem.sh ...   # with the race detector (the check of D1)
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
H=$MD/harness-step2/postingedge
PK=adapters/repos/db/vector/postingedge
tree=$1 name=$2
bin=postingedge-mem-$name.test
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT BUILT, the machine is not free: $gate"
  exit 1
fi
# A program started with go run lives in a go-build directory too, under
# b001/exe: it is not a compile (a server of another project has run so for
# weeks), and is left out.
if pgrep -fl 'go-build|go test' | grep -v '/b001/exe/' | grep -q .; then
  echo "NOT BUILT, a compile or a test is in flight:"
  pgrep -fl 'go-build|go test' | grep -v '/b001/exe/' | cut -c1-150
  exit 1
fi
FILES=$(cd "$H" && ls *_test.go)
ov=$MD/postingedge-mem-$name-overlay.json
python3 -I -B -c "
import json, sys
H, P, out = sys.argv[1], sys.argv[2], sys.argv[3]
json.dump({'Replace': {P + '/' + f: H + '/' + f for f in sys.argv[4:]}}, open(out, 'w'), indent=1)
" "$H" "$tree/$PK" "$ov" $FILES
echo "== $bin from $tree"
(cd "$tree/$PK" && go vet -overlay "$ov" -tags postingedgebench . &&
  go test -c -trimpath ${BUILD_RACE:+-race} -overlay "$ov" -tags postingedgebench -o "$MD/$bin" .) || exit 1
{
  echo "built $(date '+%Y-%m-%d %H:%M:%S') from $tree${BUILD_RACE:+, with -race}"
  git -C "$tree" log --oneline -1
  git -C "$tree" status --short
  echo "harness laid over it (md5):"
  for f in $FILES; do
    echo "  $(md5 -q "$H/$f") $f"
  done
} > "$MD/$bin.src.txt"
cat "$MD/$bin.src.txt"
