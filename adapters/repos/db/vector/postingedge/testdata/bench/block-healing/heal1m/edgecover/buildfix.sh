#!/bin/bash
# Builds a fix of the prototype for the fixes of the diagnosis, as buildcov.sh
# builds the prototype (postingedge-covheal.test): the same harness laid over
# the tree by an overlay, -trimpath, the postingedgebench tag, and the md5 of
# every harness file next to the binary, so a before and an after differ only
# by the tree.
#
#   bash buildfix.sh <tree> <name>      # heal1m/diag/postingedge-<name>.test
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
DG=$S/heal1m/diag
H=$S/heal1m/harness/postingedge
PK=adapters/repos/db/vector/postingedge
FILES="bench_night_grow_test.go bench_night_points_test.go bench_night_tables_test.go bench_heal1m_test.go bench_heal1m_coverage_test.go bench_heal1m_covscore_test.go bench_heal1m_heal_test.go"
tree=$1 name=$2
bin=postingedge-$name.test
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT BUILT, the machine is not free: $gate"
  exit 1
fi
ov=$DG/postingedge-$name-overlay.json
python3 -I -B -c "
import json, sys
H, P, out = sys.argv[1], sys.argv[2], sys.argv[3]
json.dump({'Replace': {P + '/' + f: H + '/' + f for f in sys.argv[4:]}}, open(out, 'w'), indent=1)
" "$H" "$tree/$PK" "$ov" $FILES
echo "== $bin from $tree"
(cd "$tree/$PK" && go vet -overlay "$ov" -tags postingedgebench . &&
  go test -c -trimpath -overlay "$ov" -tags postingedgebench -o "$DG/$bin" .) || exit 1
{
  echo "built $(date '+%Y-%m-%d %H:%M:%S') from $tree"
  git -C "$tree" log --oneline -1
  git -C "$tree" status --short
  echo "harness laid over it (md5):"
  for f in $FILES; do
    echo "  $(md5 -q "$H/$f") $f"
  done
} > "$DG/$bin.src.txt"
cat "$DG/$bin.src.txt"
