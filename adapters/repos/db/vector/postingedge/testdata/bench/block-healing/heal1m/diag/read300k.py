"""The report of a run of heal1m/diag/run300k.sh: python3 -I -B read300k.py <run dir>.

It reads, from the run dir: result.json (the JSON of TestHeal1MGrow, with the
counts of the healing at settled, healCounts), rusage.txt (/usr/bin/time -l),
ps.txt, iostat.txt, ioreg-before.txt and ioreg-after.txt, settings.txt, and
the three profiles with the binary named in binary.txt. It prints:

  - the run: vectors, inserts a second, settled, CPU a vector and cores;
  - the work a recent vector settled: every count of the healing divided by
    the recent vectors that settled (settledVectors), and by the blocks
    applied;
  - the split of the wall time of the workers (healConfig.timing), each bucket
    in seconds and as a share of workers x wall, and that of the callers that
    crossed blocks themselves;
  - the ten lines of most CPU, of most blocking and of most mutex delay
    (go tool pprof -top -lines).
"""

import json
import os
import re
import subprocess
import sys


def load(path):
    with open(path) as f:
        return json.load(f)


def read_text(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def num(x):
    return float(x) if isinstance(x, (int, float)) else 0.0


def io(counts, key):
    v = counts.get(key) or {}
    return num(v.get("n")), num(v.get("bytes"))


def ps_seconds(text):
    """CPU time as ps prints it: [hh:]mm:ss.ss, minutes past 60 allowed."""
    total = 0.0
    for part in text.split(":"):
        total = total * 60 + float(part)
    return total


def main():
    if len(sys.argv) != 2:
        print("usage: python3 -I -B read300k.py <run dir>")
        return 1
    run = sys.argv[1]
    settings = read_text(os.path.join(run, "settings.txt"))
    print(f"== the diagnosis {os.path.basename(run.rstrip('/'))}")
    for line in read_text(os.path.join(run, "binary.src.txt")).splitlines()[:2]:
        print(f"   {line}")
    for line in settings.splitlines():
        print(f"   {line}")
    try:
        r = load(os.path.join(run, "result.json"))
    except (OSError, ValueError) as e:
        print(f"NO RESULT: {e}")
        print(read_text(os.path.join(run, "grow.log"))[-3000:])
        return 1
    if not r.get("done"):
        print("NOTE: the run did not end (result.json is not done): what is here is up to where it got")
    h = r.get("healCounts") or {}
    marks = r.get("marks") or {}
    start, settled_mark, last = marks.get("start", {}), marks.get("settled", {}), marks.get("lastInsert", {})
    timed = num(r.get("timedVectors"))

    # The run.
    print()
    print("-- the run")
    print(f"vectors {r.get('vectors')}, base {r.get('base')}, timed {int(timed)}, callers {r.get('callers')}, "
          f"procs {r.get('procs')}, heal {r.get('heal')}")
    print(f"inserts a second {num(r.get('insertsPerSecond')):.1f} over {num(r.get('insertSeconds')):.1f} s; "
          f"settled {num(r.get('settledSeconds')):.1f} s after the start, "
          f"{num(r.get('settledAfterLastInsertSeconds')):.1f} s after the last insert"
          + (" (TIMED OUT)" if r.get("settleTimedOut") else ""))
    cpu_start = num(start.get("userNs")) + num(start.get("systemNs"))
    cpu_settled = num(settled_mark.get("userNs")) + num(settled_mark.get("systemNs"))
    cpu_last = num(last.get("userNs")) + num(last.get("systemNs"))
    wall = num(settled_mark.get("seconds")) - num(start.get("seconds"))
    wall_last = num(last.get("seconds")) - num(start.get("seconds"))
    cpu = (cpu_settled - cpu_start) / 1e9
    settled_vectors = num(h.get("settledVectors"))
    print(f"CPU start->settled {cpu:.1f} s over {wall:.1f} s = {cpu / max(wall, 1e-9):.2f} cores; "
          f"to the last insert {(cpu_last - cpu_start) / 1e9:.1f} s over {wall_last:.1f} s = "
          f"{(cpu_last - cpu_start) / 1e9 / max(wall_last, 1e-9):.2f} cores")
    print(f"CPU a timed vector {num(r.get('cpuMsPerVector')):.2f} ms (to the last insert "
          f"{num(r.get('cpuMsPerVectorToLastInsert')):.2f}); a recent vector settled "
          f"{1e3 * cpu / max(settled_vectors, 1):.2f} ms")
    user = (num(settled_mark.get("userNs")) - num(start.get("userNs"))) / 1e9
    print(f"of it user {user:.1f} s, system {cpu - user:.1f} s; queries during {r.get('duringQueries')}, "
          f"busy {num(r.get('queryBusySeconds')):.1f} s")

    rusage = read_text(os.path.join(run, "rusage.txt"))
    if rusage:
        first = rusage.strip().splitlines()[0]
        wanted = ("maximum resident set size", "voluntary context switches", "involuntary context switches",
                  "block input operations", "block output operations", "instructions retired", "cycles elapsed",
                  "peak memory footprint")
        found = []
        for line in rusage.splitlines():
            m = re.match(r"\s*(\d+)\s+(.*)$", line)
            if m and m.group(2).strip() in wanted:
                found.append(f"{m.group(2).strip()} {int(m.group(1)):,}")
        print(f"rusage of the whole process: {first.strip()}")
        if found:
            print("  " + "; ".join(found))

    samples = []
    for line in read_text(os.path.join(run, "ps.txt")).splitlines():
        parts = line.split()
        if len(parts) >= 4:
            try:
                samples.append((int(parts[0]), float(parts[1]), ps_seconds(parts[2]), int(parts[3])))
            except ValueError:
                pass
    if len(samples) >= 2:
        cores = []
        for a, b in zip(samples, samples[1:]):
            if b[0] > a[0]:
                cores.append((b[2] - a[2]) / (b[0] - a[0]))
        cores_sorted = sorted(cores)
        print(f"ps every 10 s, {len(samples)} samples: cores from the CPU time mean {sum(cores) / len(cores):.2f}, "
              f"median {cores_sorted[len(cores_sorted) // 2]:.2f}, max {cores_sorted[-1]:.2f}; RSS max "
              f"{max(s[3] for s in samples) / 1048576:.2f} GiB")

    rates = []
    for line in read_text(os.path.join(run, "iostat.txt")).splitlines():
        parts = line.split()
        if len(parts) == 4:
            try:
                rates.append((float(parts[1]), float(parts[2]), float(parts[3])))
            except ValueError:
                pass
    if rates:
        mbs = [x[2] for x in rates]
        tps = [x[1] for x in rates]
        print(f"iostat of the disk ({len(rates)} intervals of 10 s, the whole physical disk): MB/s mean "
              f"{sum(mbs) / len(mbs):.1f}, max {max(mbs):.1f}; tps mean {sum(tps) / len(tps):.0f}, max {max(tps):.0f}")
    try:
        before = int(read_text(os.path.join(run, "ioreg-before.txt")).strip())
        after = int(read_text(os.path.join(run, "ioreg-after.txt")).strip())
        print(f"ioreg: the system wrote {(after - before) / 1e9:.2f} GB during the run, "
              f"{(after - before) / max(timed, 1):.0f} B a timed vector")
    except ValueError:
        pass

    # The work a recent vector settled.
    print()
    blocks = num(h.get("blocks"))
    print(f"-- the work a recent vector settled: {int(settled_vectors)} settled ({int(num(h.get('settled')))} postings), "
          f"{int(num(h.get('arrivals')))} arrived, {int(blocks)} blocks applied")
    S = max(settled_vectors, 1)
    B = max(blocks, 1)

    def row(name, total, unit=""):
        print(f"  {name:<44} {total:>16,.0f}{unit:<3} {total / S:>12.3f} {total / B:>12.3f}")

    def row_io(name, key):
        n, b = io(h, key)
        print(f"  {name:<44} {n:>16,.0f}    {n / S:>12.3f} {n / B:>12.3f}   bytes {b:>16,.0f} {b / S:>12.0f} a settled")

    print(f"  {'':<44} {'total':>16}    {'/settled':>12} {'/block':>12}")
    row("blocks applied", blocks)
    row("  of seeds (votes)", num(h.get("centroidBlocks")))
    row("  completions", num(h.get("completions")))
    row("blocks dropped", num(h.get("blocksAborted")))
    row("  of seeds", num(h.get("abortedSeedBlocks")))
    row("  completions", num(h.get("abortedCompletions")))
    row("  at their apply", num(h.get("abortedAtApply")))
    row("seeds picked", num(h.get("seedPicks")))
    row("  votes that waited (voteSeedsThatWaited)", num(h.get("voteSeedsThatWaited")))
    row("  votes whose seed was retired", num(h.get("voteStale")))
    row("  votes whose seed was not open", num(h.get("voteGone")))
    row("completions checked (vectors)", num(h.get("completeChecked")))
    row("  badly covered", num(h.get("completeBadlyCovered")))
    row("  completions with nobody badly covered", num(h.get("completeNoneBadlyCovered")))
    row("  completions back in line for postings", num(h.get("completeRequeued")))
    row("postings loaded", num(h.get("postingsLoaded")))
    row("  by seeds", num(h.get("seedPostingsLoaded")))
    row("  by completions", num(h.get("completePostingsLoaded")))
    row("members loaded by seeds", num(h.get("seedMembersLoaded")))
    row("members loaded by completions", num(h.get("completeMembersLoaded")))
    row("ranked in seeds (recent)", num(h.get("seedRanked")))
    row("  of the seed posting", num(h.get("seedRankedOfSeed")))
    row("  in blocks applied", num(h.get("seedRankedApplied")))
    row("ranked in completions (badly covered)", num(h.get("completeRanked")))
    row("candidates kept", num(h.get("candidatesKept")))
    row("estimators made", num(h.get("estimatorsMade")))
    row("estimators kept from a crossing before", num(h.get("estimatorsReused")))
    row("code distances (crossing)", num(h.get("codeDistances")))
    row("  of completions", num(h.get("completeCodeDistances")))
    row("vote entries, first hop", num(h.get("voteFirstHopEntries")))
    row("vote entries, second hop", num(h.get("voteSecondHopEntries")))
    row("vote centroid distances", num(h.get("voteCentroidDistances")))
    row("vote recounts", num(h.get("voteRecounts")))
    row("centroid graph queries (blocks)", num(h.get("centroidGraphQueries")))
    row("centroid graph queries (completions)", num(h.get("completeGraphQueries")))
    row("exact distances", num(h.get("exactDistances")))
    row("  in the offers", num(h.get("offerExactDistances")))
    row("  in the flush of deposits", num(h.get("flushExactDistances")))
    row("  in completions", num(h.get("completeExactDistances")))
    row("inverse exact reads (decide)", num(h.get("inverseExactReads")))
    row("settle exact reads (wantFlush entries)", num(h.get("settleExactReads")))
    row("entered", num(h.get("entered")))
    row("edges written by the applies", num(h.get("edgesWritten")))
    print("  store reads:")
    row_io("member rows", "memberRowReads")
    row_io("edge rows", "edgeRowReads")
    row_io("exact vectors", "vectorReads")
    row_io("  to rank", "vectorReadsToRank")
    row_io("  for the offers", "vectorReadsToOffer")
    row_io("  for the flush", "vectorReadsToFlush")
    row_io("  to detect (completions)", "vectorReadsToDetect")
    row_io("  by completions (detect too)", "completeVectorReads")
    row_io("distance rows", "distReads")
    row_io("  by completions", "completeDistReads")
    row("lists taken to offer to (store or waiting)", num(h.get("listsTaken")))
    row_io("vote rows", "voteRowReads")
    row_io("arrival rows (inserts' provisional lists)", "arrivalRowReads")
    print("  writes:")
    row_io("lists", "listsWritten")
    row_io("marks", "marksWritten")
    row_io("pending log", "blockPendingLog")
    row_io("rows of edges", "blockRowWrites")
    row_io("journal", "blockJournal")

    w = h.get("workers") or {}
    print()
    print(f"-- the workers: {w.get('wakes')} wakes, {w.get('ticks')} ticks, {w.get('wokeEmpty')} with nothing to cross; "
          f"{w.get('steps')} steps, {w.get('emptySteps')} that found nothing")
    print(f"   flushes: by the workers {w.get('flushesByWorkers')} ({w.get('syncsByWorkers')} synced), by the callers "
          f"{w.get('flushesByCallers')} ({w.get('syncsByCallers')}), others {w.get('flushesOther')} "
          f"({w.get('syncsOther')})")
    print(f"   brake: {h.get('brakeWaits')} waits, {num(h.get('brakeWaitNs')) / 1e9:.1f} s, "
          f"{h.get('brakeBlocksCrossedByCallers')} blocks crossed by callers, B {h.get('brakeB')}, "
          f"the most recent at once {h.get('brakeMostRecent')}")
    phases = [("pick", "pickNs"), ("load", "loadNs"), ("rank", "rankNs"), ("offer", "offerNs"), ("apply", "applyNs")]
    print("   the timers of the blocks, always on (summed over blocks, all goroutines): " + ", ".join(
        f"{name} {num(h.get(key)) / 1e9:.1f} s" for name, key in phases))

    t = w.get("timing")
    print()
    if not t:
        print("-- no split of the wall time: the run was not timed (PE_HEAL_TIMING)")
    else:
        names = ["idleWait", "idleEmptyStep", "waitReadLock", "waitWriteMu", "waitWriteLock", "waitFlushWriteMu",
                 "waitPickMu", "waitStatsMu", "storeRows", "storeVoteRows", "storeVectors", "storeDists",
                 "computeHeld", "computeFree", "writeStore", "writeRest", "flushSync"]
        # Whatever the JSON has that this list does not, at the end.
        names += [x for x in (t.get("byWorkers") or {}).get("ns", {}) if x not in names]
        workers = t.get("workers") or 0
        wwall = num(t.get("workerWallNs")) / 1e9
        by = t.get("byWorkers") or {}
        ns, n = by.get("ns") or {}, by.get("n") or {}
        total = num(by.get("totalNs")) / 1e9
        print(f"-- the split of the wall time of the workers: {workers} x {wwall / max(workers, 1):.1f} s = {wwall:.1f} s "
              f"(from the open of the index to settled)")
        print(f"  {'bucket':<18} {'seconds':>10} {'share':>8} {'stretches':>12} {'mean us':>10}")
        for name in names:
            sec = num(ns.get(name)) / 1e9
            cnt = num(n.get(name))
            print(f"  {name:<18} {sec:>10.1f} {100 * sec / max(wwall, 1e-9):>7.1f}% {cnt:>12,.0f} "
                  f"{1e6 * sec / max(cnt, 1):>10.1f}")
        un = num(t.get("unaccountedNs")) / 1e9
        print(f"  {'sum':<18} {total:>10.1f} {100 * total / max(wwall, 1e-9):>7.1f}%")
        print(f"  {'not split':<18} {un:>10.1f} {100 * un / max(wwall, 1e-9):>7.1f}%  (each worker's stretch since its "
              f"last commit)")
        groups = [
            ("idle", ["idleWait", "idleEmptyStep"]),
            ("lock waits", ["waitReadLock", "waitWriteMu", "waitWriteLock", "waitFlushWriteMu", "waitPickMu",
                            "waitStatsMu"]),
            ("store reads", ["storeRows", "storeVoteRows", "storeVectors", "storeDists", "storeRead"]),
            ("compute", ["computeHeld", "computeFree"]),
            ("writes", ["writeStore", "writeRest", "flushSync"]),
        ]
        print("  " + " | ".join(
            f"{g} {100 * sum(num(ns.get(x)) for x in members) / 1e9 / max(wwall, 1e-9):.1f}%"
            for g, members in groups))
        print(f"  of idleEmptyStep, waiting for the read lock: {num(t.get('emptyStepLockWaitNs')) / 1e9:.1f} s (workers "
              f"and callers)")
        busy = total - sum(num(ns.get(x)) for x in ["idleWait", "idleEmptyStep"]) / 1e9
        print(f"  workers busy (split and not idle): {busy:.1f} s = {busy / max(wwall / max(workers, 1), 1e-9):.2f} "
              f"workers on average; of it, waiting for a lock "
              f"{sum(num(ns.get(x)) for x in groups[1][1]) / 1e9 / max(busy, 1e-9) * 100:.1f}%")
        cb = t.get("byCallers") or {}
        cns, cn = cb.get("ns") or {}, cb.get("n") or {}
        ctotal = num(cb.get("totalNs")) / 1e9
        print(f"-- the split of the callers that crossed blocks themselves: {ctotal:.1f} s")
        if ctotal > 0:
            for name in names:
                sec = num(cns.get(name)) / 1e9
                if sec > 0:
                    print(f"  {name:<18} {sec:>10.1f} {100 * sec / ctotal:>7.1f}% {num(cn.get(name)):>12,.0f}")

    # The profiles.
    binary = read_text(os.path.join(run, "binary.txt")).strip()
    # A check of the CPU profile against the rusage: on darwin the SIGPROF of
    # the profiler lands on threads in the kernel far more often than their
    # share, and the flat lines of syscalls and of the libc calls of the
    # scheduler come out larger than the whole system time of the process.
    # When they do, the profile cannot be read for the split of the CPU, only
    # the wall split and the counters can.
    cpu_path = os.path.join(run, "cpu.pprof")
    sys_seconds = None
    m = re.search(r"([\d.]+)\s+real\s+([\d.]+)\s+user\s+([\d.]+)\s+sys", rusage)
    if m:
        sys_seconds = float(m.group(3))
    if os.path.exists(cpu_path) and os.path.getsize(cpu_path) > 0 and sys_seconds is not None:
        args = ["go", "tool", "pprof", "-top", "-nodecount=400"]
        args += ([binary] if binary and os.path.exists(binary) else []) + [cpu_path]
        try:
            out = subprocess.run(args, capture_output=True, text=True, timeout=300).stdout
        except (OSError, subprocess.SubprocessError):
            out = ""
        kernel, total = 0.0, None
        leaves = re.compile(r"^(syscall\.(rawsyscalln|rawSyscall|syscall)|runtime\.(pthread_\w+|usleep|madvise|kevent|"
                            r"mach_\w+|write1|read|open|closefd|nanotime1|walltime|sigprocmask|raise|osyield|"
                            r"semasleep|semawakeup))$")
        for line in out.splitlines():
            t = re.match(r"Duration: .*Total samples = ([\d.]+)(m?s)", line.strip())
            if t:
                total = float(t.group(1)) / (1000 if t.group(2) == "ms" else 1)
            parts = line.split()
            if len(parts) >= 6 and leaves.match(parts[5]):
                v = parts[0]
                kernel += float(v[:-2]) / 1000 if v.endswith("ms") else float(v.rstrip("s") or 0)
        print()
        print(f"-- a check of the CPU profile: {kernel:.1f} s of its samples are in syscalls and the libc calls of the "
              f"scheduler (flat), against {sys_seconds:.1f} s of system time of the whole process (rusage)"
              + (f", of {total:.1f} s sampled" if total else ""))
        if kernel > 1.5 * sys_seconds:
            print("   THE PROFILE OVER-ATTRIBUTES THE KERNEL (darwin): its flat top and its cumulative shares do not split "
                  "the CPU; the wall split and the counters above do")
    # sample(1), when the run took one (DIAG_SAMPLE_AT): the leaves of the
    # stacks of every thread, running or waiting, as it sorts them.
    sample = read_text(os.path.join(run, "sample.txt"))
    if sample:
        lines = sample.splitlines()
        at = next((i for i, x in enumerate(lines) if x.startswith("Sort by top of stack")), None)
        print()
        print("-- sample(1): the leaves of the stacks of every thread, running or waiting (Sort by top of stack)")
        if at is None:
            print("   no 'Sort by top of stack' section in sample.txt")
        else:
            # The leaves of a thread that waits in the kernel, for work or for
            # a lock: the rest of the samples are of threads that run.
            waits = {"__psynch_cvwait", "__semwait_signal", "kevent", "__workq_kernreturn", "mach_msg2_trap",
                     "__psynch_mutexwait", "__select", "__ulock_wait", "__ulock_wait2", "__psynch_rw_rdlock",
                     "__psynch_rw_wrlock", "__sigsuspend", "__wait4"}
            total, waiting = 0, 0
            for x in lines[at + 1:]:
                m = re.match(r"\s*(\S+)\s+\(in [^)]*\)\s+(\d+)\s*$", x)
                if not m:
                    if total and not x.strip():
                        break
                    continue
                total += int(m.group(2))
                if m.group(1) in waits:
                    waiting += int(m.group(2))
            print(f"  {total:,} thread samples (the list stops at 5 or more a leaf): {waiting:,} in waits of the "
                  f"kernel, {total - waiting:,} of threads that run or are in another call")
            for x in lines[at + 1:at + 31]:
                if x.strip():
                    print(f"  {x.strip()[:180]}")
    # The three tops of the brief, the ten lines of most CPU, blocking and
    # mutex delay; and, to read them, the CPU by cumulative function (who calls
    # the syscalls and the scheduler the flat lines show), and the blocking
    # without the waits for work (select, channel, WaitGroup), which are the
    # idle of the workers and of the callers the split already tells.
    for title, profile, args_top in [
        ("the ten lines of most CPU", "cpu.pprof", ["-top", "-lines", "-nodecount=10"]),
        ("the thirty functions of most cumulative CPU", "cpu.pprof", ["-top", "-cum", "-nodecount=30"]),
        ("the ten lines of most blocking (delay)", "block.pprof", ["-top", "-lines", "-nodecount=10",
                                                                    "-sample_index=delay"]),
        ("the ten lines of most blocking (delay) that is not a select, a channel or a WaitGroup", "block.pprof",
         ["-top", "-lines", "-nodecount=10", "-sample_index=delay",
          "-ignore=runtime\\.selectgo|runtime\\.chanrecv|sync\\.\\(\\*WaitGroup\\)\\.Wait|sync\\.\\(\\*Cond\\)\\.Wait"]),
        ("the ten lines of most mutex delay", "mutex.pprof", ["-top", "-lines", "-nodecount=10", "-sample_index=delay"]),
        ("the twenty functions of most cumulative mutex delay", "mutex.pprof",
         ["-top", "-cum", "-nodecount=20", "-sample_index=delay"]),
    ]:
        path = os.path.join(run, profile)
        print()
        print(f"-- {title}: go tool pprof {' '.join(args_top)}")
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            print(f"   NO PROFILE: {path} is missing or empty")
            continue
        args = ["go", "tool", "pprof"] + args_top
        args += ([binary] if binary and os.path.exists(binary) else []) + [path]
        try:
            out = subprocess.run(args, capture_output=True, text=True, timeout=300)
            print(out.stdout.rstrip() or out.stderr.rstrip())
        except (OSError, subprocess.SubprocessError) as e:
            print(f"   pprof failed: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
