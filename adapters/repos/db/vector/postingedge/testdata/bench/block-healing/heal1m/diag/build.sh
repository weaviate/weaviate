#!/bin/bash
# Builds the binary of the diagnosis of the prototype of the healing by
# blocks (heal1m/diag/brief-proto.md): the tree of the prototype
# (healwt, feat/posting-edge-heal) with the harness of the ingest at 1M laid
# over it by go's -overlay, as heal1m/build.sh heal does, so nothing is written
# into that tree. The binary is heal1m/diag/postingedge-diagheal.test, a name
# timed-check.sh does not look for: it is not a timed binary.
#
#   bash build.sh
#
# Next to it, postingedge-diagheal.test.src.txt: when, the commit and the
# state of the tree, and the checksums of the harness laid over it.
# Nothing builds while timed-check.sh prints anything.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
W=$S/heal1m
DG=$W/diag
H=$W/harness/postingedge
T=$S/healwt
P=$T/adapters/repos/db/vector/postingedge
BIN=$DG/postingedge-diagheal.test
OVERLAY=$DG/overlay.json
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT BUILT, the machine is not free: $gate"
  exit 1
fi
files="bench_night_grow_test.go bench_night_points_test.go bench_night_tables_test.go bench_heal1m_test.go bench_heal1m_heal_test.go"
python3 -I -B -c "
import json, sys
H, P, out = sys.argv[1], sys.argv[2], sys.argv[3]
files = sys.argv[4].split()
json.dump({'Replace': {P + '/' + f: H + '/' + f for f in files}}, open(out, 'w'), indent=1)
" "$H" "$P" "$OVERLAY" "$files"
echo "== postingedge-diagheal.test from $T"
(cd "$P" && go vet -overlay "$OVERLAY" -tags postingedgebench . &&
  go test -c -trimpath -overlay "$OVERLAY" -tags postingedgebench -o "$BIN" .) || exit 1
{
  echo "built $(date '+%Y-%m-%d %H:%M:%S') from $T"
  git -C "$T" log --oneline -1
  git -C "$T" status --short
  echo "harness laid over it (md5):"
  for f in $files; do
    echo "  $(md5 -q "$H/$f") $f"
  done
} > "$BIN.src.txt"
cat "$BIN.src.txt"
