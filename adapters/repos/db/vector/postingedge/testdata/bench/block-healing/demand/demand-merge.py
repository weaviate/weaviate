# Merges the repeat of the runs the machine was used during into the group
# they came from: the runs of AGAIN replace the runs of the same name in FIRST,
# in their place; everything else of FIRST stays. The merged JSON says which
# runs were replaced, and from which file.
# Usage: python3 -I -B demand-merge.py FIRST.json AGAIN.json OUT.json
import json
import sys

first_path, again_path, out_path = sys.argv[1:4]
with open(first_path) as f:
    first = json.load(f)
with open(again_path) as f:
    again = json.load(f)

repeated = {run["run"]: run for run in again.get("runs") or []}
names = [run["run"] for run in first.get("runs") or []]
missing = [name for name in repeated if name not in names]
if missing:
    sys.exit("not in %s: %s" % (first_path, ", ".join(missing)))
if json.dumps(first.get("today"), sort_keys=True) != json.dumps(again.get("today"), sort_keys=True):
    sys.exit("the index of today is not the same in the two files")

first["runs"] = [repeated.get(run["run"], run) for run in first["runs"]]
first["repeatedRuns"] = {"runs": list(repeated), "from": again_path}
with open(out_path, "w") as f:
    json.dump(first, f)
print("replaced %s in %s" % (", ".join(repeated), out_path))
