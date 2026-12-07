"""The steps of the server test of feat/posting-edge-edgelog-node (edgelog-handoff.md),
against a running Weaviate: python3 -I -B pe.py <step> [args]

  import <class> <from> <to> <log>   create the class if absent (posting-edge, the
                                     defaults but distance), and import rows
                                     [from, to) of dbpedia 1M through REST batches
                                     of 500, each row with an id of its own (a row
                                     imported again is the same object); one line
                                     every 10 000 to <log>
  query <class> <out.json>           the 100 first test vectors, nearVector limit 10:
                                     the property i of every answer, in order
  same <a.json> <b.json>             how many of the queries give other answers
  switch <class> <out.json>          POST the switch endpoint for every shard of the
                                     class; writes and prints its JSON
  count <class>                      how many objects the class holds (Aggregate)
  verify <class> <n> <every>         of the rows [0, n): how many objects are missing
                                     (HEAD by id), and of every <every>-th row, how
                                     many are not their own nearest (nearVector
                                     limit 1 with the row's own vector)
  ready                              waits until the server is ready (2 min at most)

REST on 127.0.0.1:8080, the debug listener on 127.0.0.1:6060. The dataset is
dbpedia-openai 1M (1 536 dimensions, cosine), as train.f32 and test.f32 of
little-endian float32 rows, in $PE_DATASET (default below).
"""

import json
import os
import struct
import sys
import time
import urllib.error
import urllib.request
import uuid

REST = "http://127.0.0.1:8080"
DEBUG = "http://127.0.0.1:6060"
DATA = os.environ.get("PE_DATASET", os.path.expanduser("~/Documents/datasets/dbpedia-openai-1000k-angular.bin"))
DIM = 1536
BATCH = 500
QUERIES = 100


def http(method, url, body=None, timeout=600):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        return json.loads(raw) if raw else None


def stamp():
    return time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}"


def ensure_class(cls):
    try:
        http("GET", f"{REST}/v1/schema/{cls}")
        return
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
    http("POST", f"{REST}/v1/schema", {
        "class": cls,
        "vectorizer": "none",
        "vectorIndexType": "postingedge",
        "vectorIndexConfig": {"distance": "cosine"},
        "properties": [{"name": "i", "dataType": ["int"]}],
    })


def do_import(cls, start, end, logpath):
    ensure_class(cls)
    log = open(logpath, "a")
    begin = time.time()
    with open(os.path.join(DATA, "train.f32"), "rb") as f:
        f.seek(4 * DIM * start)
        done = start
        while done < end:
            n = min(BATCH, end - done)
            vecs = struct.unpack(f"<{DIM * n}f", f.read(4 * DIM * n))
            # An id of its own for every row, so that a row imported again
            # (after a kill, its batch maybe in) is the same object.
            objs = [{"class": cls, "id": row_id(cls, done + j),
                     "properties": {"i": done + j}, "vector": list(vecs[j * DIM:(j + 1) * DIM])}
                    for j in range(n)]
            res = http("POST", f"{REST}/v1/batch/objects", {"objects": objs})
            errs = [o for o in res if (o.get("result") or {}).get("errors")]
            if errs:
                log.write(f"{stamp()} batch at {done}: {len(errs)} errors, first {json.dumps(errs[0]['result'])[:300]}\n")
                log.flush()
                sys.exit(1)
            done += n
            # Every batch acknowledged, so that a kill knows what was in.
            log.write(f"{stamp()} {cls}: acked {done}\n")
            log.flush()
            if done % 10000 == 0 or done == end:
                log.write(f"{stamp()} {cls}: {done} in, {(done - start) / (time.time() - begin):.0f} a second\n")
                log.flush()
    log.write(f"{stamp()} {cls}: rows [{start}, {end}) imported in {time.time() - begin:.1f} s\n")
    log.flush()


def queries():
    with open(os.path.join(DATA, "test.f32"), "rb") as f:
        raw = f.read(4 * DIM * QUERIES)
    vecs = struct.unpack(f"<{DIM * QUERIES}f", raw)
    return [list(vecs[q * DIM:(q + 1) * DIM]) for q in range(QUERIES)]


def do_query(cls, out):
    answers = []
    for vec in queries():
        q = "{ Get { %s(nearVector: {vector: %s}, limit: 10) { i } } }" % (cls, json.dumps(vec))
        res = http("POST", f"{REST}/v1/graphql", {"query": q})
        if res.get("errors"):
            raise SystemExit(f"query failed: {json.dumps(res['errors'])[:300]}")
        answers.append([o["i"] for o in res["data"]["Get"][cls]])
    json.dump(answers, open(out, "w"))
    print(f"{stamp()} {cls}: {len(answers)} queries, {sum(len(a) for a in answers)} answers -> {out}")


def do_same(a, b):
    x, y = json.load(open(a)), json.load(open(b))
    differ = sum(1 for p, q in zip(x, y) if p != q)
    print(f"{differ} of {len(x)} queries give other answers ({a} against {b})")
    return differ


def do_switch(cls, out):
    req = urllib.request.Request(f"{DEBUG}/debug/index/switch-to-rows/vector?collection={cls}", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            status, body = r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        status, body = e.code, e.read().decode()
    open(out, "w").write(body)
    print(f"{stamp()} switch of {cls}: HTTP {status}: {body}")
    return status


def do_count(cls):
    q = "{ Aggregate { %s { meta { count } } } }" % cls
    res = http("POST", f"{REST}/v1/graphql", {"query": q})
    n = res["data"]["Aggregate"][cls][0]["meta"]["count"]
    print(f"{stamp()} {cls}: {n} objects")
    return n


def row_id(cls, i):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{cls}/{i}"))


def do_verify(cls, n, every):
    missing = []
    for i in range(n):
        req = urllib.request.Request(f"{REST}/v1/objects/{cls}/{row_id(cls, i)}", method="HEAD")
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                if r.status != 204:
                    missing.append(i)
        except urllib.error.HTTPError:
            missing.append(i)
    not_self, asked = [], 0
    with open(os.path.join(DATA, "train.f32"), "rb") as f:
        for i in range(0, n, every):
            f.seek(4 * DIM * i)
            vec = list(struct.unpack(f"<{DIM}f", f.read(4 * DIM)))
            q = "{ Get { %s(nearVector: {vector: %s}, limit: 1) { i } } }" % (cls, json.dumps(vec))
            res = http("POST", f"{REST}/v1/graphql", {"query": q})
            if res.get("errors"):
                raise SystemExit(f"query failed: {json.dumps(res['errors'])[:300]}")
            got = res["data"]["Get"][cls]
            asked += 1
            if not got or got[0]["i"] != i:
                not_self.append((i, got[0]["i"] if got else None))
    print(f"{stamp()} {cls}: of rows [0, {n}), {len(missing)} missing (first {missing[:10]}); "
          f"{len(not_self)} of {asked} sampled are not their own nearest (first {not_self[:10]})")
    return len(missing)


def do_ready():
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            urllib.request.urlopen(f"{REST}/v1/.well-known/ready", timeout=2)
            print(f"{stamp()} ready")
            return
        except Exception:  # noqa: BLE001
            time.sleep(0.5)
    raise SystemExit("the server is not ready after 2 minutes")


def main():
    step, args = sys.argv[1], sys.argv[2:]
    if step == "import":
        do_import(args[0], int(args[1]), int(args[2]), args[3])
    elif step == "query":
        do_query(args[0], args[1])
    elif step == "same":
        sys.exit(1 if do_same(args[0], args[1]) else 0)
    elif step == "switch":
        sys.exit(0 if do_switch(args[0], args[1]) == 200 else 1)
    elif step == "count":
        do_count(args[0])
    elif step == "verify":
        sys.exit(1 if do_verify(args[0], int(args[1]), int(args[2])) else 0)
    elif step == "ready":
        do_ready()
    else:
        print(__doc__)
        sys.exit(2)


if __name__ == "__main__":
    main()
