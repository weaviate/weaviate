#!/bin/bash
# Builds the heap harness of the frozen base (memedges-diag/brief-phase6.md,
# item 1) as buildmem.sh builds that of the RAM mode: the files of
# memedges-diag/harness-base/postingedge laid over the package of the frozen
# tree by go's -overlay (bench_heal1m_test.go replaces the untracked one of
# that tree; the bench_base_*_test.go files are added), -trimpath, the
# postingedgebench tag, and the md5 of every harness file next to the binary.
# Nothing is written into the tree: the overlay, the binary and its
# provenance go to memedges-diag. The same gate first: nothing is built while
# a timed session runs or waits, or while a compile or a test is in flight.
#
#   bash buildbase-tree.sh <tree> <name>   # memedges-diag/postingedge-base-<name>.test
#
# A copy of buildbase.sh that takes the tree and the name (6 December, the
# timing of the fix of the index held after a panic, on the PR branch m2):
# buildbase.sh is left as it is, for the frozen base.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
H=$MD/harness-base/postingedge
TREE=${1:?the tree to build from}
name=${2:?the name of the binary: postingedge-base-<name>.test}
case $name in
*[!A-Za-z0-9._-]*)
  echo "the name is letters, digits, dots and dashes"
  exit 1
  ;;
esac
PK=adapters/repos/db/vector/postingedge
bin=postingedge-base-$name.test
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT BUILT, the machine is not free: $gate"
  exit 1
fi
if pgrep -fl 'go-build|go test' | grep -v '/b001/exe/' | grep -q .; then
  echo "NOT BUILT, a compile or a test is in flight:"
  pgrep -fl 'go-build|go test' | grep -v '/b001/exe/' | cut -c1-150
  exit 1
fi
head=$(git -C "$TREE" log -1 --format=%h)
FILES=$(cd "$H" && ls *_test.go)
# The harness of the frozen base leans on the bench files of the night, which
# are in that tree untracked and not in another one: they are laid over too,
# read from the frozen tree, which is not touched.
NIGHT=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/reach/src/$PK
NIGHTFILES=${NIGHT_FILES:-bench_night_grow_test.go bench_night_points_test.go bench_night_tables_test.go}
ov=$MD/postingedge-base-$name-overlay.json
python3 -I -B -c "
import json, os, sys
H, P, out, N = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
names = sys.argv[5:]
at = names.index('--')
rep = {P + '/' + f: H + '/' + f for f in names[:at]}
for f in names[at + 1:]:
    if not os.path.exists(P + '/' + f):
        rep[P + '/' + f] = N + '/' + f
json.dump({'Replace': rep}, open(out, 'w'), indent=1)
" "$H" "$TREE/$PK" "$ov" "$NIGHT" $FILES -- $NIGHTFILES
echo "== $bin from $TREE"
(cd "$TREE/$PK" && go vet -overlay "$ov" -tags postingedgebench . &&
  go test -c -trimpath -overlay "$ov" -tags postingedgebench -o "$MD/$bin" .) || exit 1
{
  echo "built $(date '+%Y-%m-%d %H:%M:%S') from $TREE"
  git -C "$TREE" log --oneline -1
  git -C "$TREE" status --short
  echo "harness laid over it (md5):"
  for f in $FILES; do
    echo "  $(md5 -q "$H/$f") $f"
  done
  echo "bench files of the night laid over it, from the frozen tree (md5):"
  for f in $NIGHTFILES; do
    [ -e "$TREE/$PK/$f" ] || echo "  $(md5 -q "$NIGHT/$f") $f"
  done
} > "$MD/$bin.src.txt"
cat "$MD/$bin.src.txt"
