#!/usr/bin/env python3
# Where the CPU of the healing by blocks goes (crossbench/brief.md, part 1).
# Reads the result of TestSimHeal run with PE_PROFILE (profile.sh) and, for
# every arm with a profile, the profile itself (gzipped pprof protobuf, read
# here with no library), and gives the CPU in ms a vector arrived:
#   - by the user's five parts (cruce, votos, asentar, inversas,
#     contabilidad), split into what the cost of the counters counts (the
#     crossings, the completions, the deposits read on settling) and what it
#     does not (the votes, the plan, the loops of settle, the search of the
#     postings nearest to a vector, the provisional lists);
#   - by piece (the label trozo), with the region of the counters each lies in;
#   - next to the counters of the same steps, region by region, so that the
#     two can be checked against each other; and the profile against the
#     resource usage of the process over its window (its coverage);
#   - the functions that take most of each part.
# The samples of no label are the background work of the garbage collector
# and of the runtime: the counters (getrusage of the process) carry them in
# whatever region they fell, the labels cannot.
#
# Usage: python3 -I -B breakdown.py RESULT.json [--top 12] [--ref OTHER.json]
#        python3 -I -B breakdown.py A.json --same B.json
#   --ref OTHER.json   the counters of the same arms and steps in another run
#                      (the 1M chain, heal/1m/codearms.json): what the profile
#                      costs, and how the steps compare
#   --same B.json      only: whether the lists, the searches and the counters
#                      that do not depend on the clock are the same in every
#                      checkpoint of the arms the two share (a profile must
#                      not change what the simulation does)
#   --profdir DIR      where the profiles are, when they were moved
import argparse
import collections
import gzip
import json
import os
import re
import sys

ap = argparse.ArgumentParser()
ap.add_argument("result")
ap.add_argument("--top", type=int, default=12)
ap.add_argument("--ref")
ap.add_argument("--same")
ap.add_argument("--profdir")
a = ap.parse_args()

PARTS = ["cruce", "votos", "asentar", "inversas", "contabilidad"]

# The region of the counters every piece lies in: cross (crossCpu*, around
# crossAll), complete (completionCpuSeconds), settle (codeSettleCpuSeconds),
# vote (voteCpuSeconds), arrival (arrival.cpuSeconds, which the cost replaces
# by the one given), graph (the nearestGraph* CPU), or none.
REGION = {
    "cruce/rank": "cross", "cruce/exactas": "cross", "inversas/inversas": "cross",
    "contabilidad/oferta": "cross", "contabilidad/bloque": "cross",
    "asentar/lote-rank": "complete", "asentar/lote-exactas": "complete",
    "asentar/mal-rank": "complete", "asentar/mal-exactas": "complete", "contabilidad/completar": "complete",
    "asentar/deposito": "settle", "contabilidad/deposito": "settle",
    "votos/recuento": "vote",
    "contabilidad/llegada": "arrival",
    "fuera/grafo": "graph",
    "votos/plan": None, "asentar/cercanos": None, "contabilidad/settle": None, "contabilidad/plan": None,
    "contabilidad/provisional": None, "contabilidad/cierre": None, "contabilidad/contadores": None,
    "fuera/retirada": None, "fuera/medida": None,
}
COUNTED = ("cross", "complete", "settle")
REGION_NAMES = {
    "cross": "los cruces (crossAll)",
    "complete": "completar (rank, exactas, ofertas)",
    "settle": "leer el depósito al asentarse",
    "vote": "contar los votos (vote)",
    "arrival": "la llegada simulada (lista provisional, avisos)",
    "graph": "el grafo de centroides (solo contadores)",
}


def num(x, d=3):
    if x is None:
        return "–"
    s = "%.*f" % (d, x)
    whole, _, frac = s.partition(".")
    sign = ""
    if whole.startswith("-"):
        sign, whole = "−", whole[1:]
    groups = []
    while len(whole) > 3:
        groups.insert(0, whole[-3:])
        whole = whole[:-3]
    groups.insert(0, whole)
    out = sign + " ".join(groups)
    return out + ("." + frac if frac else "")


def table(header, rows):
    print("| " + " | ".join(header) + " |")
    print("| " + " | ".join("---" for _ in header) + " |")
    for r in rows:
        print("| " + " | ".join(str(c) for c in r) + " |")
    print()


# --- the protobuf of a profile, read with no library ---

def varint(buf, i):
    shift = result = 0
    while True:
        b = buf[i]
        i += 1
        result |= (b & 0x7F) << shift
        if b < 0x80:
            return result, i
        shift += 7


def fields(buf):
    """Every field of a message: (number, wire type, value), the value an int
    for a varint or a fixed width, the bytes for a length-delimited one."""
    i, n = 0, len(buf)
    while i < n:
        key, i = varint(buf, i)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, i = varint(buf, i)
        elif wire == 1:
            value = int.from_bytes(buf[i:i + 8], "little")
            i += 8
        elif wire == 2:
            size, i = varint(buf, i)
            value = buf[i:i + size]
            i += size
        elif wire == 5:
            value = int.from_bytes(buf[i:i + 4], "little")
            i += 4
        else:
            raise ValueError("wire type %d" % wire)
        yield number, wire, value


def ints(wire, value):
    """A repeated integer field, packed or not."""
    if wire == 0:
        return [value]
    out, i = [], 0
    while i < len(value):
        v, i = varint(value, i)
        out.append(v)
    return out


def read_profile(path):
    with open(path, "rb") as f:
        raw = f.read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    strings, samples, locations, functions, sample_types = [], [], {}, {}, []
    period = 0
    for number, wire, value in fields(raw):
        if number == 1:
            st = dict((n, v) for n, _, v in fields(value))
            sample_types.append((st.get(1, 0), st.get(2, 0)))
        elif number == 2:
            locs, values, labels = [], [], []
            for n, w, v in fields(value):
                if n == 1:
                    locs += ints(w, v)
                elif n == 2:
                    values += ints(w, v)
                elif n == 3:
                    lab = dict((ln, lv) for ln, _, lv in fields(v))
                    labels.append((lab.get(1, 0), lab.get(2, 0)))
            samples.append((locs, values, labels))
        elif number == 4:
            loc_id, lines = 0, []
            for n, w, v in fields(value):
                if n == 1:
                    loc_id = v
                elif n == 4:
                    line = dict((ln, lv) for ln, _, lv in fields(v))
                    lines.append(line.get(1, 0))
            locations[loc_id] = lines
        elif number == 5:
            fn = dict((n, v) for n, _, v in fields(value))
            functions[fn.get(1, 0)] = fn.get(2, 0)
        elif number == 6:
            strings.append(value.decode("utf-8", "replace"))
        elif number == 12:
            period = value
    types = [(strings[t], strings[u]) for t, u in sample_types]
    try:
        at = types.index(("cpu", "nanoseconds"))
    except ValueError:
        sys.exit("%s: no cpu/nanoseconds sample type (%s)" % (path, types))
    out = []
    for locs, values, labels in samples:
        stack = []
        for loc in locs:
            # The lines of a location, the innermost (inlined) first.
            stack += [strings[functions.get(f, 0)] for f in locations.get(loc, [])]
        out.append((values[at], stack, dict((strings[k], strings[v]) for k, v in labels)))
    return out, period


def short(fn):
    """A function name without the module paths, those of the type parameters
    of a generic one too."""
    return re.sub(r"(?:[\w.\-]+/)+", "", fn)


# --- the results ---

def load(path):
    with open(path) as f:
        return json.load(f)


def window_work(arm, steps):
    """The work of the healed checkpoints of the given steps, by step."""
    out = collections.OrderedDict()
    for cp in arm.get("checkpoints") or []:
        if cp.get("phase") == "healed" and cp.get("label") in steps and cp.get("work"):
            out[cp["label"]] = cp["work"]
    return out


def counters(works):
    """The counters of a set of steps, summed: CPU in seconds, and the
    vectors."""
    c = collections.Counter()
    for w in works:
        c["vectors"] += w.get("vectors", 0)
        c["cross"] += w.get("crossCpuUserSeconds", 0) + w.get("crossCpuSystemSeconds", 0)
        c["complete"] += w.get("completionCpuSeconds", 0)
        c["settle"] += w.get("codeSettleCpuSeconds", 0)
        c["vote"] += w.get("voteCpuSeconds", 0)
        c["arrival"] += (w.get("arrival") or {}).get("cpuSeconds", 0)
        c["detect"] += w.get("completionDetectSeconds", 0)
        for k in ("nearestGraphDetection", "nearestGraphBatchRule", "nearestGraphCoverage"):
            c["graph"] += (w.get(k) or {}).get("cpuSeconds", 0)
        c["voteNanos"] += w.get("voteRecountNanos", 0)
        c["voteUsedNanos"] += w.get("voteUsedRecountNanos", 0)
        c["voteLists"] += w.get("voteFirstHopRecentLists", 0) + w.get("voteFirstHopOldLists", 0)
        c["voteUsedLists"] += w.get("voteUsedFirstHopRecentLists", 0) + w.get("voteUsedFirstHopOldLists", 0)
        c["codeDistances"] += w.get("codeDistances", 0)
        c["completionCodeDistances"] += w.get("completionCodeDistances", 0)
        c["estimators"] += w.get("estimators", 0)
        c["inverseReads"] += w.get("codeInverseReads", 0)
        c["settleReads"] += w.get("codeSettleReads", 0)
        c["completionExact"] += w.get("completionExactDistances", 0)
    return c


def ms(seconds, n):
    return 1e3 * seconds / n if n else None


SCALED = ("cross", "complete", "settle", "vote", "arrival", "graph")


def scaled(pieces, c):
    """The pieces of a profile, in ns, with those of a region the counters
    time scaled so that the region sums to its counter: the profile gives
    the split inside the region, the counter its total. The profile of this
    machine (darwin, setitimer) loses samples where many threads run at
    once, so the raw sums of the parallel regions fall short of the
    counters; the regions of one thread do not. A piece of no region is left
    as it is."""
    region_ns = collections.Counter()
    for p, v in pieces.items():
        region_ns[REGION.get(p)] += v
    factor = {}
    for r in SCALED:
        if region_ns[r] > 0 and c[r] > 0:
            factor[r] = c[r] * 1e9 / region_ns[r]
    return {p: v * factor.get(REGION.get(p), 1.0) for p, v in pieces.items()}, factor


# --- --same ---

STABLE_WORK = (
    "vectors", "healed", "rounds", "blocks", "postingsLoaded", "pairsOfTheSeedCrossed", "nearPairsCrossed",
    "selfCrossings", "exactVectorsRead", "exactVectorsUsed", "estimators", "codeDistances", "exactDistances",
    "entriesEntered", "entriesOfThePairsOfTheSeed", "entriesOfTheSamePosting", "completionVectorsChecked",
    "completionVectorsCompleted", "completionVectorsBadlyCovered", "completions", "completionPostingsLoaded",
    "completionCodeDistances", "completionExactDistances", "completionEntriesEntered", "codeInverseReads",
    "codeSettleReads", "voteRecounts", "voteFirstHopRecentLists", "voteFirstHopOldLists", "voteSecondHopEntries",
    "voteUsedRecounts", "voteUsedFirstHopRecentLists", "voteUsedFirstHopOldLists", "voteUsedSecondHopEntries",
    "voteEdgesRowsNoCache", "voteEdgesRowsSeedCache",
)


def same(first, second):
    others = {arm["arm"]: arm for arm in second.get("arms") or []}
    mine = [arm["arm"] for arm in first.get("arms") or []]
    bad = 0
    if not mine:
        print("%s no tiene ningún brazo" % a.result)
        return 1
    for name in others:
        if name not in mine:
            print("%s: no está en %s" % (name, a.result))
            bad += 1
    for arm in first.get("arms") or []:
        other = others.get(arm["arm"])
        if not other:
            print("%s: no está en %s" % (arm["arm"], a.same))
            bad += 1
            continue
        mine, theirs = arm.get("checkpoints") or [], other.get("checkpoints") or []
        both = min(len(mine), len(theirs))
        diffs = collections.Counter()
        first_diff = {}
        for i in range(both):
            x, y = mine[i], theirs[i]
            where = "%s %s" % (x.get("label"), x.get("phase"))
            if (x.get("label"), x.get("phase")) != (y.get("label"), y.get("phase")):
                diffs["el orden de las medidas"] += 1
                first_diff.setdefault("el orden de las medidas", where)
            for key in ("lists", "search", "allQueries"):
                if x.get(key) != y.get(key):
                    diffs[key] += 1
                    first_diff.setdefault(key, where)
            wx, wy = x.get("work") or {}, y.get("work") or {}
            for key in STABLE_WORK:
                if wx.get(key) != wy.get(key):
                    diffs["work." + key] += 1
                    first_diff.setdefault("work." + key, where)
        if len(mine) != len(theirs):
            diffs["el número de medidas"] += 1
            first_diff.setdefault("el número de medidas", "%d frente a %d" % (len(mine), len(theirs)))
        if arm.get("unfinished") or other.get("unfinished"):
            diffs["sin acabar"] += 1
            first_diff.setdefault("sin acabar", "el brazo")
        if diffs:
            bad += 1
            print("%s: DISTINTO en %d medidas comunes: %s" % (arm["arm"], both, "; ".join(
                "%s en %d (la primera, %s)" % (k, v, first_diff[k]) for k, v in sorted(diffs.items()))))
        else:
            print("%s: igual en las %d medidas (listas, búsquedas y %d contadores que no dependen del reloj)" % (
                arm["arm"], both, len(STABLE_WORK)))
    return bad


if a.same:
    sys.exit(1 if same(load(a.result), load(a.same)) else 0)


# --- the breakdown ---

res = load(a.result)
ref = load(a.ref) if a.ref else None
given = res.get("arrivalMsGiven") or 0
print("**%s:** %s vectores en %s postings, GOMAXPROCS %s; llegada contada en el coste: %s ms por vector.\n" % (
    os.path.basename(a.result), num(res.get("vectors"), 0), num(res.get("livePostings"), 0), res.get("gomaxprocs"),
    num(given, 2) if given else "la medida aquí"))

any_profile = False
for arm in res.get("arms") or []:
    prof = arm.get("profile")
    if not prof:
        print("%s: sin perfil\n" % arm["arm"])
        continue
    any_profile = True
    path = prof["file"]
    if a.profdir:
        path = os.path.join(a.profdir, os.path.basename(path))
    samples, period = read_profile(path)
    steps = prof.get("steps") or []
    works = window_work(arm, steps)
    c = counters(works.values())
    n = c["vectors"]
    if not n:
        print("%s: el perfil no cubre ninguna medida sanada\n" % arm["arm"])
        continue

    by_piece = collections.Counter()
    by_piece_step = collections.Counter()
    flat = collections.defaultdict(collections.Counter)
    cum = collections.defaultdict(collections.Counter)
    total = 0
    for value, stack, labels in samples:
        total += value
        piece = labels.get("trozo", "")
        part = labels.get("parte", "(sin etiqueta)")
        by_piece[piece] += value
        by_piece_step[(piece, labels.get("paso", ""))] += value
        if stack:
            flat[part][stack[0]] += value
        for fn in set(stack):
            cum[part][fn] += value

    def pms(ns):
        return 1e-6 * ns / n

    unknown = sorted(p for p in by_piece if p and p not in REGION)
    print("## %s\n" % arm["arm"])
    print("El perfil cubre %s (%s vectores llegados); %s s de reloj; CPU del proceso en su ventana %s s, del perfil %s s "
          "(cobertura %s %%, periodo %s ms). La retirada, las medidas y el grafo de centroides van aparte (fuera).\n" % (
              ", ".join(steps), num(n, 0), num(prof.get("seconds"), 1), num(prof.get("cpuSeconds"), 1),
              num(total / 1e9, 1), num(100 * total / 1e9 / prof["cpuSeconds"], 1) if prof.get("cpuSeconds") else "–",
              num(period / 1e6, 1)))
    if unknown:
        print("Trozos que este lector no conoce (van a su parte, sin región): %s\n" % ", ".join(unknown))

    # The five parts: what the cost of the counters counts and what it does
    # not, the votes apart; scaled to the counters region by region.
    sc, factor = scaled(by_piece, c)
    used_time = c["voteUsedNanos"] / c["voteNanos"] if c["voteNanos"] else None
    used_lists = c["voteUsedLists"] / c["voteLists"] if c["voteLists"] else None
    rows = []
    sums = collections.Counter()
    for part in PARTS:
        mine = [p for p in sc if p.startswith(part + "/") and p != "contabilidad/llegada"]
        inside = sum(sc[p] for p in mine if REGION.get(p) in COUNTED)
        outside = sum(sc[p] for p in mine if REGION.get(p) not in COUNTED)
        raw = sum(by_piece[p] for p in mine)
        note = ""
        if part == "votos" and sc.get("votos/recuento"):
            recount = sc["votos/recuento"]
            note = "de él, recontar los votos: %s; los recuentos que planean un bloque, %s por tiempo y %s por listas" % (
                num(pms(recount)), num(pms(recount * used_time)) if used_time is not None else "–",
                num(pms(recount * used_lists)) if used_lists is not None else "–")
        if part == "contabilidad" and sc.get("contabilidad/llegada"):
            note = "sin la llegada simulada, %s (el coste cuenta %s en su lugar)" % (
                num(pms(sc["contabilidad/llegada"])), num(given, 2))
        rows.append([part, num(pms(inside)), num(pms(outside)), num(pms(inside + outside)), num(pms(raw)), note])
        sums["inside"] += inside
        sums["outside"] += outside
        sums["raw"] += raw
    rows.append(["**las cinco**", "**%s**" % num(pms(sums["inside"])), "**%s**" % num(pms(sums["outside"])),
                 "**%s**" % num(pms(sums["inside"] + sums["outside"])), num(pms(sums["raw"])), ""])
    cost = ms(c["cross"] + c["complete"] + c["settle"], n)
    rows.append(["el coste de los contadores, sin la llegada", num(cost), "", "", "",
                 "con la llegada contada: %s" % num((cost or 0) + given)])
    print("**Las cinco partes, ms de CPU por vector llegado.** Dentro: en las regiones que cuenta el coste (los cruces, "
          "completar, leer el depósito), escaladas a sus contadores: el perfil da el reparto dentro de cada región, el "
          "contador su total, y su suma es el coste. Fuera: lo demás del sanado, que el coste no cuenta (los votos "
          "escalados a su contador; lo que no tiene contador, tal cual). La última columna, el perfil sin escalar.\n")
    table(["parte", "dentro del coste", "fuera del coste", "en total", "perfil crudo", ""], rows)
    print("Factores de escala (contador / perfil) por región: %s.\n" % ", ".join(
        "%s %s" % (REGION_NAMES[r], num(f, 2)) for r, f in factor.items()))

    rows = []
    for piece in sorted(by_piece, key=lambda p: (p == "", p.split("/")[0] not in PARTS, p)):
        region = REGION.get(piece, "?") if piece else "(GC y runtime)"
        rows.append([piece or "(sin etiqueta)", num(pms(sc[piece])), num(pms(by_piece[piece])),
                     num(100 * by_piece[piece] / total, 1), REGION_NAMES.get(region, region or "ninguna")])
    print("**Por trozo:**\n")
    table(["trozo", "ms por vector, escalado", "crudo", "% del perfil", "región de los contadores"], rows)

    rows = []
    for region in ("cross", "complete", "settle", "vote", "arrival", "graph"):
        prof_ns = sum(v for p, v in by_piece.items() if REGION.get(p) == region)
        counter = ms(c[region], n)
        if not prof_ns and not counter:
            continue
        rows.append([REGION_NAMES[region], num(counter), num(pms(prof_ns)),
                     num(pms(prof_ns) / counter, 3) if counter else "–"])
    rows.append(["buscar los postings más cercanos (reloj, en ninguna CPU)", "%s s de reloj" % num(c["detect"], 1),
                 num(pms(by_piece.get("asentar/cercanos", 0))), ""])
    print("**Frente a los contadores de los mismos pasos,** ms por vector llegado (los contadores leen el uso de recursos del "
          "proceso alrededor de cada región: llevan el GC de fondo que cayó en ella, que el perfil deja sin etiqueta):\n")
    table(["región", "contador", "perfil", "perfil / contador"], rows)
    print("Por vector llegado en la ventana: %s distancias por código en los cruces, %s estimadores, %s en completar; "
          "%s lecturas inversas, %s del depósito, %s exactas de completar.\n" % (
              num(c["codeDistances"] / n, 0), num(c["estimators"] / n, 1), num(c["completionCodeDistances"] / n, 0),
              num(c["inverseReads"] / n, 1), num(c["settleReads"] / n, 1), num(c["completionExact"] / n, 1)))

    # Step by step: the parts and the cost of the counters.
    rows = []
    for step, w in works.items():
        cs = counters([w])
        ns = cs["vectors"]
        mine, _ = scaled({p: v for (p, st), v in by_piece_step.items() if st == step}, cs)
        row = [step]
        for part in PARTS:
            v = sum(val for p, val in mine.items() if p.startswith(part + "/") and p != "contabilidad/llegada")
            row.append(num(1e-6 * v / ns))
        row.append(num(ms(cs["cross"] + cs["complete"] + cs["settle"], ns)))
        row.append(num(ms(cs["vote"], ns)))
        rows.append(row)
    print("**Paso a paso,** ms por vector llegado del paso, escalados a los contadores del paso, sin la llegada:\n")
    table(["paso"] + PARTS + ["coste de los contadores", "votos (contador)"], rows)

    if ref:
        theirs = next((x for x in ref.get("arms") or [] if x.get("arm") == arm["arm"]), None)
        if theirs:
            rw = window_work(theirs, steps)
            rows = []
            for step, w in works.items():
                cs, cr = counters([w]), counters([rw[step]]) if step in rw else None
                rows.append([step, num(ms(cs["cross"], cs["vectors"])), num(ms(cr["cross"], cr["vectors"])) if cr else "–",
                             num(ms(cs["complete"], cs["vectors"])), num(ms(cr["complete"], cr["vectors"])) if cr else "–",
                             num(ms(cs["vote"], cs["vectors"])), num(ms(cr["vote"], cr["vectors"])) if cr else "–",
                             num(cs["codeDistances"] / cs["vectors"], 0),
                             num(cr["codeDistances"] / cr["vectors"], 0) if cr else "–"])
            print("**Los contadores frente a %s** (otra sesión: la diferencia es la del perfil y la de la máquina):\n" %
                  os.path.basename(a.ref))
            table(["paso", "cruces, aquí", "allí", "completar, aquí", "allí", "votos, aquí", "allí",
                   "distancias por código, aquí", "allí"], rows)
        else:
            print("(%s no tiene el brazo %s)\n" % (a.ref, arm["arm"]))

    print("**Las funciones que más se llevan,** propias (la hoja de la pila) y acumuladas, ms por vector llegado:\n")
    for part in PARTS + ["fuera", "(sin etiqueta)"]:
        if part not in flat:
            continue
        rows = []
        for fn, v in flat[part].most_common(a.top):
            rows.append([short(fn), num(pms(v)), num(pms(cum[part][fn]))])
        print("*%s*\n" % part)
        table(["función", "propia", "acumulada"], rows)

if not any_profile:
    sys.exit("ningún brazo de %s tiene perfil" % a.result)
