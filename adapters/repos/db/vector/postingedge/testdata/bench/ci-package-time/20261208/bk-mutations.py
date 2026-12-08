"""Mutations of the production code of the posting-edge package of the backup
tree, each with the unit tests that must turn red with it.

Run:  python3 -I -B bk-mutations.py <tree> <out file>

For each mutation: the file is rewritten with one change (the text must be
there exactly once), the named tests run with the race detector, and the
file is put back as it was, whatever happens. Nothing is committed.
"""

import os
import subprocess
import sys

PKG = "adapters/repos/db/vector/postingedge"

MUTATIONS = [
    {
        "name": "search.go: no scoreFar in the search in memory",
        "file": "search.go",
        "old": "\tif err := search.scoreFar(); err != nil {",
        "new": "\tif err := error(nil); err != nil {",
        "run": "^TestSearchFarFromEverything$",
    },
    {
        "name": "search.go: the limit of loads never stops a search",
        "file": "search.go",
        "old": "|| loaded >= limit {",
        "new": "|| (loaded >= limit && false) {",
        "run": "^TestSearchFarFromEverything$",
    },
    {
        "name": "disk.go: no scoreFar in the search on disk",
        "file": "disk.go",
        "old": "\tif err := search.scoreFar(); err != nil {",
        "new": "\tif err := error(nil); err != nil {",
        "run": "^(TestPersistentFarVectorsFindThemselves|TestPersistentFarVectorsAfterACrash|"
        "TestPersistentFarListMadeAgainInTheBackground|TestFarVectorsOutOfAFilter|"
        "TestPersistentFarVectorsOfABackup)$",
    },
    {
        "name": "persistent.go: the ef of the request is dropped",
        "file": "persistent.go",
        "old": "p.searchIndex(ctx, vector, k, allow, params.EFOrZero(), stats)",
        "new": "p.searchIndex(ctx, vector, k, allow, 0, stats)",
        "run": "^TestPersistentSearchRequestEF$",
    },
    {
        "name": "persistent_filter.go: the filtered search drops the ef asked",
        "file": "persistent_filter.go",
        "old": "\tsearch.ef = askedEF",
        "new": "\tsearch.ef = 0",
        "run": "^TestPersistentSearchRequestEF$",
    },
    {
        "name": "persistent_backup.go: the mark of the centroid graph is linked, not copied",
        "file": "persistent_backup.go",
        "old": "\tif g.graphMarked {",
        "new": "\tif g.graphMarked && false {",
        "run": "^(TestPersistentBackupRestoresTheIndexItTook|TestPersistentBackupCopiesWhatChangesInPlace)$",
    },
    {
        "name": "persistent_build.go: vectors missing aside do not refuse the index",
        "file": "persistent_build.go",
        "old": "\tif len(missing) > 0 {",
        "new": "\tif len(missing) > 0 && false {",
        "run": "^TestPersistentCleansWhatABuildLeft$",
    },
    {
        "name": "persistent_maintenance.go: a byte short of room lays out",
        "file": "persistent_maintenance.go",
        "old": "free < layoutRoom(writes) {",
        "new": "free < layoutRoom(writes)-1 {",
        "run": "^TestPersistentLaysOutOnlyWithRoomOnTheDisk$",
    },
    {
        "name": "search.go: the filter leaves nobody out",
        "file": "search.go",
        "old": "if gone || allow != nil && !allow.Contains(docID) {",
        "new": "if gone || allow != nil && !allow.Contains(docID) && false {",
        "run": "^(TestPersistentFilteredSearch|TestGrowFilteredSearchEqualsMemory)$",
    },
    {
        "name": "persistent.go: a drop that did not end is not finished",
        "file": "persistent.go",
        "old": "\t} else if dropping {",
        "new": "\t} else if dropping && false {",
        "run": "^TestPersistentDropThatDidNotEnd$",
    },
]


# The list of far vectors when a posting that holds one of its vectors
# splits: what the tests of the list on disk no longer ran once their base
# was built in one go. Chosen with a third argument, "far".
FAR_TESTS = (
    "^(TestPersistentFarVectorsFindThemselves|TestPersistentFarVectorsOfBeforeTheHistogramTells|"
    "TestPersistentFarVectorsAfterACrash|TestPersistentFarListMadeAgainInTheBackground|"
    "TestPersistentFarListMadeAgainNextToFlushes|TestFarVectorsOutOfAFilter|TestPersistentFarVectorsOfABackup)$"
)
MUTATIONS_FAR = [
    {
        "name": "grow_far.go: a vector of the list keeps the posting it was in when its posting changes",
        "file": "grow_far.go",
        "old": "\tcase in && held.posting != p:\n\t\theld.posting = p\n",
        "new": "\tcase in && held.posting != p:\n",
        "run": FAR_TESTS,
    },
    {
        "name": "grow_far.go: a split that changes the list does not publish it",
        "file": "grow_far.go",
        "old": "\t\tif g.judgeFar(docID, child, code, dist, false) {\n\t\t\tchanged = true\n\t\t}\n\t}\n\tif changed {\n",
        "new": "\t\tif g.judgeFar(docID, child, code, dist, false) {\n\t\t\tchanged = true\n\t\t}\n\t}\n\tif changed && false {\n",
        "run": FAR_TESTS,
    },
]


def main():
    tree, out_path = sys.argv[1], sys.argv[2]
    if len(sys.argv) > 3 and sys.argv[3] == "far":
        MUTATIONS[:] = MUTATIONS_FAR
    pkg_dir = os.path.join(tree, PKG)
    lines = []

    def say(text):
        lines.append(text)
        with open(out_path, "w") as out:
            out.write("\n".join(lines) + "\n")

    for m in MUTATIONS:
        path = os.path.join(pkg_dir, m["file"])
        with open(path) as f:
            original = f.read()
        count = original.count(m["old"])
        if count != 1:
            say("SKIPPED %s: the text is there %d times" % (m["name"], count))
            continue
        try:
            with open(path, "w") as f:
                f.write(original.replace(m["old"], m["new"]))
            proc = subprocess.run(
                ["go", "test", "-trimpath", "-race", "-count", "1", "-run", m["run"], "./" + PKG + "/"],
                cwd=tree,
                capture_output=True,
                text=True,
                timeout=1500,
            )
            output = proc.stdout + proc.stderr
        except subprocess.TimeoutExpired:
            output, proc = "TIMEOUT", None
        finally:
            with open(path, "w") as f:
                f.write(original)
        failed = sorted({line.strip() for line in output.splitlines() if line.strip().startswith("--- FAIL")})
        built = "[build failed]" not in output and "[setup failed]" not in output
        if proc is None:
            verdict = "TIMEOUT"
        elif not built:
            verdict = "DID NOT BUILD"
        elif proc.returncode != 0 and failed:
            verdict = "RED"
        elif proc.returncode == 0:
            verdict = "GREEN (the mutation is not caught)"
        else:
            verdict = "FAILED with no test named"
        say("%s: %s" % (verdict, m["name"]))
        for line in failed:
            say("    " + line)
        if verdict in ("DID NOT BUILD", "FAILED with no test named"):
            for line in output.splitlines()[:12]:
                say("    | " + line)
    say("END")


main()
