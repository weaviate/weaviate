#!/bin/bash
# quiet.sh: waits until no compile and no test is in flight and no timed
# session has its marker up, three looks in a row 10 s apart, and returns.
# What a go run started lives under b001/exe and is not a compile.
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
seen=0
while [ "$seen" -lt 3 ]; do
  busy=$(pgrep -fl 'go-build|go test|golangci-lint' | grep -v '/b001/exe/' | head -n 1 | cut -c 1-120)
  gate=$(bash $S/timed-check.sh)
  if [ -z "$busy" ] && [ -z "$gate" ]; then
    seen=$((seen + 1))
  else
    seen=0
  fi
  sleep 10
done
date "+%H:%M:%S quiet"
