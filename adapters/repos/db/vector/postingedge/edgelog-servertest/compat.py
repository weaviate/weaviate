"""The steps of compat.sh, against a running Weaviate:

  python3 -I -B compat.py write <class> <vector name or ""> <n> <out.json>
      create the class (posting-edge, cosine; a named vector when a name is
      given), import rows [0, n) of dbpedia 1M by REST batches of 500, and
      keep the answers of the 20 first test vectors, limit 10
  python3 -I -B compat.py read <class> <vector name or ""> <answers.json>
      how many objects the class holds, and whether the 20 queries answer,
      and the same as in the file

The dataset is in $PE_DATASET, as for pe.py.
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
DATA = os.environ.get("PE_DATASET", os.path.expanduser("~/Documents/datasets/dbpedia-openai-1000k-angular.bin"))
DIM = 1536
BATCH = 500
QUERIES = 20


def http(method, url, body=None, timeout=600):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        return json.loads(raw) if raw else None


def stamp():
    return time.strftime("%H:%M:%S")


def create(cls, name):
    index = {"vectorIndexType": "postingedge", "vectorIndexConfig": {"distance": "cosine"}}
    body = {"class": cls, "properties": [{"name": "i", "dataType": ["int"]}]}
    if name:
        body["vectorConfig"] = {name: dict(index, vectorizer={"none": {}})}
    else:
        body.update(index, vectorizer="none")
    http("POST", f"{REST}/v1/schema", body)


def write(cls, name, n, out):
    create(cls, name)
    begin = time.time()
    with open(os.path.join(DATA, "train.f32"), "rb") as f:
        done = 0
        while done < n:
            k = min(BATCH, n - done)
            vecs = struct.unpack(f"<{DIM * k}f", f.read(4 * DIM * k))
            objs = []
            for j in range(k):
                vec = list(vecs[j * DIM:(j + 1) * DIM])
                obj = {"class": cls, "id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{cls}/{done + j}")),
                       "properties": {"i": done + j}}
                if name:
                    obj["vectors"] = {name: vec}
                else:
                    obj["vector"] = vec
                objs.append(obj)
            res = http("POST", f"{REST}/v1/batch/objects", {"objects": objs})
            errs = [o for o in res if (o.get("result") or {}).get("errors")]
            if errs:
                raise SystemExit(f"batch at {done}: {len(errs)} errors, first {json.dumps(errs[0]['result'])[:300]}")
            done += k
    print(f"{stamp()} {cls}: {n} imported in {time.time() - begin:.1f} s")
    answers, err = query(cls, name)
    if err:
        raise SystemExit(f"{cls}: the queries failed with the binary that wrote it: {err}")
    json.dump(answers, open(out, "w"))
    print(f"{stamp()} {cls}: {len(answers)} queries answered -> {out}")


def query(cls, name):
    with open(os.path.join(DATA, "test.f32"), "rb") as f:
        raw = f.read(4 * DIM * QUERIES)
    vecs = struct.unpack(f"<{DIM * QUERIES}f", raw)
    answers = []
    for q in range(QUERIES):
        vec = json.dumps(list(vecs[q * DIM:(q + 1) * DIM]))
        target = f', targetVectors: ["{name}"]' if name else ""
        gql = "{ Get { %s(nearVector: {vector: %s%s}, limit: 10) { i } } }" % (cls, vec, target)
        res = http("POST", f"{REST}/v1/graphql", {"query": gql})
        if res.get("errors"):
            return None, json.dumps(res["errors"])[:600]
        answers.append([o["i"] for o in res["data"]["Get"][cls]])
    return answers, None


def read(cls, name, path):
    try:
        res = http("POST", f"{REST}/v1/graphql", {"query": "{ Aggregate { %s { meta { count } } } }" % cls})
        if res.get("errors"):
            print(f"{stamp()} {cls}: the count failed: {json.dumps(res['errors'])[:600]}")
        else:
            print(f"{stamp()} {cls}: {res['data']['Aggregate'][cls][0]['meta']['count']} objects")
    except urllib.error.HTTPError as e:
        print(f"{stamp()} {cls}: the count failed: HTTP {e.code} {e.read().decode()[:600]}")
    answers, err = query(cls, name)
    if err:
        print(f"{stamp()} {cls}: the queries fail: {err}")
        return
    before = json.load(open(path))
    differ = sum(1 for a, b in zip(before, answers) if a != b)
    print(f"{stamp()} {cls}: the queries answer; {differ} of {len(answers)} differ from those of the binary that wrote it")


def main():
    step, args = sys.argv[1], sys.argv[2:]
    if step == "write":
        write(args[0], args[1], int(args[2]), args[3])
    elif step == "read":
        read(args[0], args[1], args[2])
    else:
        print(__doc__)
        sys.exit(2)


if __name__ == "__main__":
    main()
