"""Splits the running thread samples of a macOS sample(1) report by phase.

    python3 -I -B samplesplit.py <sample.txt>

sample(1) prints, for every thread, a call tree whose nodes carry how many
of the samples went through them. A leaf's count is the samples whose stack
ended there. A sample whose leaf is a wait of the kernel (cvwait, semwait,
kevent, ...) is a thread that is not running: left out. Every other leaf is
put in the first phase found walking its stack from the leaf up, so a phase
is inclusive of what it calls (a decode under loadSome is loadSome's), and
GC work done by a mutator (assists) goes to the GC only if no phase of ours
is above it... no: GC is checked first, from the leaf up, so assists count
as GC wherever they happen.
"""

import re
import sys
from collections import Counter

WAITS = ("__psynch_cvwait", "__semwait_signal", "kevent", "__psynch_mutexwait",
         "mach_msg2_trap", "__workq_kernreturn", "__select", "__ulock_wait", "__wait4",
         "nanosleep", "__sigsuspend")

# phases, checked from the leaf up; the first function name that matches wins
PHASES = [
    ("GC", re.compile(r"runtime\.(gcBgMarkWorker|gcDrain|gcAssistAlloc|scanobject|scanObject|scanSpan|"
                      r"tryDeferToSpanScan|markroot|sweepone|bgsweep|bgscavenge|scavenge|gcMark|"
                      r"spanInlineMarkBits|wbBuf|greyobject|scanblock|scanstack)")),
    ("alloc (mallocgc)", re.compile(r"runtime\.(mallocgc|newobject|makeslice|growslice|mapassign|makemap|"
                                    r"newarray|rawstring|concatstring|mcache|mheap|allocSpan)")),
    ("heal: votes (voteSome)", re.compile(r"\(\*healBlock\)\.voteSome")),
    ("heal: compose (pickMu)", re.compile(r"\(\*growHeal\)\.compose")),
    ("heal: pick", re.compile(r"\(\*growHeal\)\.(pickVotes|pickAny|pickSeed|bestSeed|pickCompletion)")),
    ("heal: load (loadSome)", re.compile(r"\(\*healBlock\)\.loadSome")),
    ("heal: read exact/dists (readSome)", re.compile(r"\(\*healBlock\)\.readSome")),
    ("heal: rank", re.compile(r"\(\*healBlock\)\.rank")),
    ("heal: decide/offer", re.compile(r"\(\*healBlock\)\.(decide|offerByCode|offer|offerCompletion)")),
    ("heal: flush deposits", re.compile(r"\(\*healBlock\)\.flush")),
    ("heal: completion detect", re.compile(r"\(\*healBlock\)\.(detectSome|prepareCompletion)")),
    ("heal: apply", re.compile(r"\(\*growHeal\)\.(apply|write)")),
    ("Flush / sync", re.compile(r"\(\*Persistent\)\.Flush|\(\*growIndex\)\.sync")),
    ("arrival (heal arrive/provisional)", re.compile(r"\(\*growHeal\)\.(arrive|provisional|came)")),
    ("insert path (AddBatch etc.)", re.compile(r"\(\*Persistent\)\.(AddBatch|addInBatches|applyBatch|applyIfDue)")),
    ("search (queries)", re.compile(r"\(\*Persistent\)\.(SearchByVector|search)|\(\*growIndex\)\.search")),
    ("brake", re.compile(r"\(\*Persistent\)\.admitHeal|\(\*healBrake\)")),
    ("heal: other (run)", re.compile(r"\(\*growHeal\)\.run|healStep|healAll")),
    ("runtime scheduler", re.compile(r"runtime\.(schedule|findRunnable|mcall|park_m|stopm|startm|wakep|"
                                     r"notewakeup|semasleep|semawakeup|lock2|unlock2|osyield|usleep|"
                                     r"sysmon|ready|goready|runqsteal|netpoll|morestack|newstack)")),
]


def parse(path):
    """Yields (count, leaf name, stack names root-first) for every leaf."""
    stack = []  # (depth, name, count)
    in_graph = False
    nodes = []
    for line in open(path, errors="replace"):
        if line.startswith("Call graph:"):
            in_graph = True
            continue
        if not in_graph:
            continue
        if line.startswith("Total number in stack") or line.startswith("Sort by top of stack"):
            break
        m = re.match(r"^(\s*[+!:| ]*)(\d+) (.*)$", line.rstrip("\n"))
        if not m:
            continue
        depth = len(m.group(1))
        count = int(m.group(2))
        name = m.group(3)
        name = re.sub(r"\s+\(in .*$", "", name)
        nodes.append((depth, count, name))
    # a node is a leaf if the next node is not deeper
    for i, (depth, count, name) in enumerate(nodes):
        while stack and stack[-1][0] >= depth:
            stack.pop()
        stack.append((depth, name, count))
        # self count = count minus the counts of the direct children
        direct = 0
        k = i + 1
        child_depth = None
        while k < len(nodes) and nodes[k][0] > depth:
            if child_depth is None:
                child_depth = nodes[k][0]
            if nodes[k][0] == child_depth:
                direct += nodes[k][1]
            k += 1
        own = count - direct
        if own > 0:
            yield own, name, [s[1] for s in stack]


def main():
    path = sys.argv[1]
    phases = Counter()
    waits = 0
    running = 0
    leaves = Counter()
    for count, leaf, names in parse(path):
        if any(leaf.startswith(w) for w in WAITS):
            waits += count
            continue
        running += count
        leaves[leaf.split(" ")[0]] += count
        phase = "other"
        for name in reversed(names):
            hit = None
            for label, rx in PHASES:
                if rx.search(name):
                    hit = label
                    break
            if hit:
                phase = hit
                break
        phases[phase] += count
    print(f"thread samples: {waits + running}, waiting in the kernel {waits}, running {running}")
    print(f"{'phase (first match from the leaf up)':45s} {'samples':>9s} {'share':>7s}")
    for label, n in phases.most_common():
        print(f"{label:45s} {n:9d} {100 * n / running:6.1f}%")
    print("\nthe running leaves:")
    for leaf, n in leaves.most_common(25):
        print(f"  {n:7d} {100 * n / running:5.1f}%  {leaf}")


main()
