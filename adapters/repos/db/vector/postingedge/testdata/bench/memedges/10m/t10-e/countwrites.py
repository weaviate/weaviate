# What a run of the index writes, by file: a sampler of its directory, next to
# the run (bench-report.md, "Los 7.7 KB por vector sin atribuir a 1M").
#
#   python3 -I -B countwrites.py <index dir> <out.tsv> [interval seconds]
#
# Every interval (0.2 s by default) it lists every file under the directory
# with its size, and keeps, for every file it ever saw (by inode: a file that
# is given another name is the same file), the first and the last instant it
# saw it, its largest size, and the sum of the growths between two samples (a
# file that is truncated and written again, as the journal is, writes more
# than its largest size). It ends when the directory is gone, or with SIGTERM
# or SIGINT, and writes one line a file:
#
#   class  inode  first_s  last_s  max_bytes  grown_bytes  names
#
# Next to it, in <out.tsv>.series.tsv, a line a class every five seconds with
# what its files have grown by so far, so that what was written up to an
# instant of the run (its last insert) can be read:
#
#   unix_s  class  files  grown_bytes
#
# The classes are by name: the exact vectors of a generation, the tables of
# slots, the journal, the log of the lists and its checkpoints, and, in the
# store, the log of a bucket (.wal), a segment a memtable was flushed to and
# a segment a compaction wrote (its name joins two segments, or it was first
# seen as a .tmp of such a name). What it cannot see: a file made and removed
# between two samples, and bytes written over bytes of a file that does not
# grow. It reads nothing but names and sizes.
import os
import re
import signal
import sys
import time


def classify(rel, tmp_compaction):
    name = os.path.basename(rel)
    if re.fullmatch(r"vectors-\d+\.f32", name) or name == "vectors.f32":
        return "vectors"
    if re.fullmatch(r"slots-\d+\.u32", name):
        return "slots"
    if name == "journal.log":
        return "journal"
    if re.fullmatch(r"edges-\d+\.log", name):
        return "edge-log"
    if re.fullmatch(r"edges-\d+\.ckpt(\.tmp)?", name):
        return "edge-checkpoint"
    if name.endswith(".wal"):
        return "store-wal"
    if ".db" in name and name.startswith("segment-"):
        stem = name.split(".db")[0]
        if "_" in stem or tmp_compaction:
            return "store-compacted"
        return "store-flushed"
    if "bloom" in name or name.endswith(".cna") or name.endswith(".metadata"):
        return "store-other"
    if "commitlog" in rel or re.fullmatch(r"\d+(\.condensed|\.sorted|\.snapshot.*)?", name):
        return "centroid-graph-log"
    return "other"


def joined_names(names):
    # A compaction writes a .tmp whose name joins two segments, and gives it
    # the name of a segment afterwards.
    return any("_" in os.path.basename(n).split(".db")[0] for n in names if ".db" in n)


def by_class(files):
    totals = {}
    for rec in files.values():
        cls = classify(rec[5][-1], joined_names(rec[5]))
        n, grown = totals.get(cls, (0, 0))
        totals[cls] = (n + 1, grown + rec[3])
    return totals


def main():
    root, out = sys.argv[1], sys.argv[2]
    interval = float(sys.argv[3]) if len(sys.argv) > 3 else 0.2
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    # Waits for the directory to be there: the run makes it.
    while not os.path.isdir(root) and not stop:
        time.sleep(interval)
    start = time.time()
    files = {}
    seen_dir = False
    series = open(out + ".series.tsv", "w")
    series.write("unix_s\tclass\tfiles\tgrown_bytes\n")
    next_series = time.time() + 5
    while not stop:
        now = time.time() - start
        any_file = False
        stack = [root]
        while stack:
            path = stack.pop()
            try:
                entries = list(os.scandir(path))
            except OSError:
                continue
            for entry in entries:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                        continue
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                any_file = True
                rel = os.path.relpath(entry.path, root)
                rec = files.get(st.st_ino)
                if rec is None:
                    files[st.st_ino] = [now, now, st.st_size, st.st_size, st.st_size, [rel]]
                    continue
                rec[1] = now
                if rel not in rec[5]:
                    rec[5].append(rel)
                if st.st_size > rec[4]:
                    rec[3] += st.st_size - rec[4]
                rec[4] = st.st_size
                rec[2] = max(rec[2], st.st_size)
        if any_file:
            seen_dir = True
        elif seen_dir and not os.path.isdir(root):
            break
        if time.time() >= next_series:
            stamp = time.time()
            for cls, (n, grown) in sorted(by_class(files).items()):
                series.write("%.1f\t%s\t%d\t%d\n" % (stamp, cls, n, grown))
            series.flush()
            next_series = stamp + 5
        time.sleep(interval)
    stamp = time.time()
    for cls, (n, grown) in sorted(by_class(files).items()):
        series.write("%.1f\t%s\t%d\t%d\n" % (stamp, cls, n, grown))
    series.close()
    with open(out, "w") as f:
        f.write("class\tinode\tfirst_s\tlast_s\tmax_bytes\tgrown_bytes\tnames\n")
        for ino, (first, last, largest, grown, _, names) in sorted(files.items(), key=lambda kv: kv[1][0]):
            f.write("%s\t%d\t%.1f\t%.1f\t%d\t%d\t%s\n" % (
                classify(names[-1], joined_names(names)), ino, first, last, largest, grown, " | ".join(names)))


if __name__ == "__main__":
    main()
