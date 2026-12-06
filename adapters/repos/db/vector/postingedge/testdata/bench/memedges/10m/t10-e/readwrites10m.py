"""What a load of 10M wrote, by class of file: python3 -I -B readwrites10m.py <writes.tsv> <start unix s> <insert seconds>

Reads the table by file that countwrites.py leaves (class, inode, first_s,
last_s, max_bytes, grown_bytes, names) and its series (<writes.tsv>.series.tsv:
unix_s, class, files, grown_bytes). At 10M the sampler takes a sample every
2 s, and a compaction that ends between two samples is only ever seen under
its final name, which countwrites.py counts as a segment flushed from a
memtable. So the segments of the store are classed again here by the level
in their name: l0 is a segment flushed from a memtable, l1 and above the
output of a compaction.

A file counts as of the load when it was first seen before the last insert;
what it grew after it is counted with it (the split at the last insert by
class, exact, is that of the series).
"""
import collections
import re
import sys


def main():
    path, start, seconds = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
    last = start + seconds
    series = collections.defaultdict(list)
    with open(path + ".series.tsv") as f:
        f.readline()
        for line in f:
            u, c, n, b = line.rstrip("\n").split("\t")
            series[c].append((float(u), int(n), int(b)))
    t0 = min(v[0][0] for v in series.values())
    print("the timed inserts start %.1f s before the first sample; the last insert %.1f s after it" % (t0 - start, last - t0))
    print()
    print("-- by class as countwrites.py classed them (the series): files and GB grown, at the last insert and at the end")
    tot1 = tot2 = 0
    for c in sorted(series):
        at = (0, 0, 0)
        for row in series[c]:
            if row[0] <= last:
                at = row
            else:
                break
        end = series[c][-1]
        tot1 += at[2]
        tot2 += end[2]
        print("  %-20s %7d %9.3f | %7d %9.3f" % (c, at[1], at[2] / 1e9, end[1], end[2] / 1e9))
    print("  %-20s %7s %9.3f | %7s %9.3f" % ("all", "", tot1 / 1e9, "", tot2 / 1e9))

    rel = last - t0
    by = collections.defaultdict(lambda: [0, 0, 0, 0])
    levels = collections.defaultdict(lambda: [0, 0])
    with open(path) as f:
        f.readline()
        for line in f:
            p = line.rstrip("\n").split("\t")
            c, first, grown, names = p[0], float(p[2]), int(p[5]), p[6]
            if not c.startswith("store"):
                continue
            final = names.split(" | ")[-1]
            bucket = final.split("/")[1]
            kind = "other (bloom, counts)"
            if ".wal" in final:
                kind = "write-ahead log"
            elif ".db" in final:
                m = re.search(r"\.l(\d+)\.", names)
                level = int(m.group(1)) if m else -1
                kind = "flushed from a memtable (l0)" if level == 0 else "output of a compaction (l1+)"
                if first <= rel:
                    levels[(bucket, level)][0] += 1
                    levels[(bucket, level)][1] += grown
            v = by[(bucket, kind)]
            if first <= rel:
                v[0] += 1
                v[1] += grown
            else:
                v[2] += 1
                v[3] += grown
    print()
    print("-- the store by bucket, its segments classed by level: files and GB, first seen before the last insert | after it")
    sums = collections.defaultdict(lambda: [0, 0])
    kinds = collections.defaultdict(lambda: [0, 0])
    for k in sorted(by):
        v = by[k]
        sums[k[0]][0] += v[1]
        sums[k[0]][1] += v[3]
        kinds[k[1]][0] += v[1]
        kinds[k[1]][1] += v[3]
        print("  %-46s %-30s %6d %8.3f | %6d %8.3f" % (k[0], k[1], v[0], v[1] / 1e9, v[2], v[3] / 1e9))
    print()
    for b in sorted(sums):
        print("  %-46s %-30s %6s %8.3f | %6s %8.3f" % (b, "all", "", sums[b][0] / 1e9, "", sums[b][1] / 1e9))
    print()
    all1 = sum(v[0] for v in kinds.values())
    for k in sorted(kinds):
        print("  %-46s %-30s %6s %8.3f | %6s %8.3f   %5.1f %% of the load's" % ("every bucket", k, "", kinds[k][0] / 1e9, "", kinds[k][1] / 1e9, 100 * kinds[k][0] / all1))
    print("  %-46s %-30s %6s %8.3f" % ("every bucket", "all", "", all1 / 1e9))
    print()
    print("-- the segments of the load by level (files, GB)")
    for k in sorted(levels):
        print("  %-46s l%-3d %6d %8.3f" % (k[0], k[1], levels[k][0], levels[k][1] / 1e9))


main()
