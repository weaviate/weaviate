"""Whether a fix passed its short run, by the rule written in the report.

    python3 -I -B decide-fix.py <before run dir> <after run dir>

The rule (amendments 1, 4 and 6 of the diagnosis): the CPU a vector of the
last tenth falls by more than 10 %, or the inserts a second rise by more than
10 %, against the before; and the loads at 0.99 after settling rise by no
more than 7.7 % (the difference between the two base growths at 1M). Prints
the measures and PASS or FAIL, and exits 0 on PASS, 1 on FAIL, 2 when a
measure is missing.
"""

import importlib.util
import os
import sys

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("fixmetrics_lib", os.path.join(here, "fixmetrics_lib.py"))
lib = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lib)

before, after = lib.run(sys.argv[1]), lib.run(sys.argv[2])
need = ["cpu_ms_last_tenth", "inserts_s", "loads_0.99"]
missing = [k for k in need if before.get(k) is None or after.get(k) is None]
for k in need + ["wait_pmu_share", "posting_loads_vector", "recents_seed_block", "loads_0.95"]:
    print(f"{k}: before {before.get(k)} after {after.get(k)}")
if missing:
    print("MISSING:", ", ".join(missing))
    sys.exit(2)
cpu = after["cpu_ms_last_tenth"] / before["cpu_ms_last_tenth"] - 1
ins = after["inserts_s"] / before["inserts_s"] - 1
q99 = after["loads_0.99"] / before["loads_0.99"] - 1
better = cpu < -0.10 or ins > 0.10
quality = q99 <= 0.077
print(f"CPU a vector {100 * cpu:+.1f} %, inserts {100 * ins:+.1f} %, loads at 0.99 {100 * q99:+.1f} %")
if better and quality:
    print("PASS")
    sys.exit(0)
print("FAIL:", "no 10 % gain" if not better else "", "quality" if not quality else "")
sys.exit(1)
