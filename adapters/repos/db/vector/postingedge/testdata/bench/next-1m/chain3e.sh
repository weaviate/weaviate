#!/bin/bash
# The fourth chain of the night of 2026-11-28 to 29: 10M grown with the next
# branch, 1M with one caller, and the repeats of the 1M growth with the
# levers off and with the split reading ahead alone. Every binary is built
# before; nothing here builds.
# Usage: chain3e.sh "<levers>"
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
N=$S/night2829
LEVERS=$1
one() { # name script args...
  local name=$1
  shift
  date "+== %Y-%m-%d %H:%M:%S $name starts"
  caffeinate -i -s bash "$@" > $N/$name.out 2>&1
  date "+== %Y-%m-%d %H:%M:%S $name ended, exit $?"
}
one next10m $S/next/next10m.sh "$LEVERS"
one next1m-c1 $S/next/next1m-c.sh "c1-on" "$LEVERS"
one next1m-rep $S/next/next1m-c.sh "off-2 prefetch-2 off-3 prefetch-3" ""
date "+== %Y-%m-%d %H:%M:%S the chain is over"
