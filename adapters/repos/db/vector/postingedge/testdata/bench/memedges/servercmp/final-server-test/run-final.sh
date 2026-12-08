#!/bin/bash
# run-final.sh: the server test of the branch for Rodrigo with the final
# candidate (d328b3dccf) in it (edgelog-servertest/run.sh of the tree
# rodrigo3: import 100 000, switch to rows, restart, SIGKILL in the middle of
# an import, the limit of sources of the queries, the meta moved aside). It
# waits for the timed runs of others to end, builds the server with
# -trimpath, waits for a machine with no compile or test in flight, puts up
# the marker of a timed session for the test (its import is timed by pe.py)
# and takes it down at the end. It removes nothing: the data directory is
# left to be looked at.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
R=$S/rodrigo3
ST=$S/servertest/final
BIN=$S/servercmp/weaviate-final-d328b3dccf
mkdir -p "$ST"
bash $S/ciwork/wait-free.sh
date '+%H:%M:%S the build starts'
(cd "$R" && git log --oneline -1 | cut -c 1-60 && go build -trimpath -o "$BIN" ./cmd/weaviate-server) || exit 1
date '+%H:%M:%S built'
bash $S/step1/quiet.sh
echo "the server test of the branch for Rodrigo (servertest/run-final.sh), since $(date '+%Y-%m-%d %H:%M:%S')" > "$S/timed-session.lock"
trap 'rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock' EXIT
BIN="$BIN" DATA="$ST/data" OUT="$ST/out" bash "$R/adapters/repos/db/vector/postingedge/edgelog-servertest/run.sh" > "$ST/run.out" 2>&1
status=$?
date "+%H:%M:%S the server test ended, exit $status"
tail -n 5 "$ST/run.out" | cut -c 1-160
