#!/usr/bin/env python3
# The short table of part 4 the user asked for on 2026-12-01 at 15:05, read
# from the points the reader dumps (time.py --dump): for every run given, at
# the two instants of HFresh (its last insert and its queues empty), our
# estimated latency warm and cold next to that measured of HFresh, at 0.95 and
# at 0.99; when we are within 10 % of the quality of today (the loads at 0.95
# and at 0.99 no more than 10 % over those of the index of today of the same
# invocation, both, from that checkpoint on) and when we settle; and those
# times divided by the two of HFresh. In both readings of the clock: the first
# (processors of its own) and the second (the 10 cores shared while vectors
# arrive). Usage:
#   table4.py LABEL:POINTS.json:RUN:SIZE [...]
# SIZE is 1M or 10M, which picks the line of latency and HFresh's numbers.
import json
import sys

SIZES = {
    # instants of HFresh (last insert, queues empty), s; the line of the
    # grown index, ms at no load and a load, warm and cold; HFresh at 0.95
    # and 0.99, warm and cold, ms; the range of loads the line was fitted in.
    "1M": {"t": (136, 198), "warm": (0.20, 0.059), "cold": (2.21, 0.123),
           "hf95": (3.40, 51.96), "hf99": (15.21, 182.11), "range": (18.7, 72.4)},
    "10M": {"t": (2250, 3294), "warm": (0.42, 0.072), "cold": (3.09, 0.182),
            "hf95": (18.45, 92.62), "hf99": (87.91, 595.74), "range": (19.5, 62.9)},
}


# The spread of today's index between growths of the same code, as a
# reference that decides nothing (the user's order of 2026-12-01 at 16:40):
# loads at 0.95 and 0.99 of every growth, measured by the bench of the node
# (1 000 queries), not by the simulation.
REF = {
    "1M": ("los seis crecimientos de `next` a 1M de la medida de las palancas (29 de noviembre, 8 llamadores)",
           [18.78, 18.42, 18.86, 18.26, 17.32, 18.92], [68.98, 71.08, 68.25, 75.09, 75.13, 79.49]),
    "10M": ("los tres crecimientos a 10M: la base el 27, la base otra vez el 29 y `next` con tres palancas el 28",
            [19.53, 20.67, 19.09], [62.90, 62.08, 57.00]),
}


def num(x, d=2):
    if x is None:
        return "–"
    s = f"{x:,.{d}f}".replace(",", " ")
    return s.replace("-", "−")


def latency(cfg, loads):
    if loads is None:
        return None, None
    w, c = cfg["warm"], cfg["cold"]
    return w[0] + w[1] * loads, c[0] + c[1] * loads


def at_instant(points, t, reading):
    """The checkpoint at instant t of the reading; once the run has settled
    before t, the settled index, which does not change after."""
    label = f"t{t}:r{reading}"
    for p in points:
        if p["label"] in (label, f"t{t}:r12"):
            return p
    settled = next((p for p in points if p["label"] == "settled"), None)
    if settled and clock_of(settled, reading) <= t:
        return settled
    return None


def clock_of(p, reading):
    return p["clock"] if reading == 1 else p["clock2"]


def within_from(points, reading, limit=10.0, limit95=None):
    """The first checkpoint, in the order of the clock of the reading, from
    which on the loads at 0.95 are within limit95 % (limit if not given) and
    those at 0.99 within limit % of today's; and the one before it, for the
    interval."""
    if limit95 is None:
        limit95 = limit
    seq = sorted((p for p in points if p["label"] == "arrived" or p["label"] == "settled"
                  or p["label"].endswith(f":r{reading}") or p["label"].endswith(":r12")),
                 key=lambda p: clock_of(p, reading))

    def ok(p):
        return p.get("over95") is not None and p.get("over99") is not None and \
            p["over95"] <= limit95 and p["over99"] <= limit

    for i, p in enumerate(seq):
        if all(ok(q) for q in seq[i:]):
            return p, (seq[i - 1] if i > 0 else None)
    return None, (seq[-1] if seq else None)


def main():
    rows = []
    for arg in sys.argv[1:]:
        # The run name has colons of its own: the label is the first field,
        # the path the second, the size the last, and the run what is between.
        parts = arg.split(":")
        label, path, size = parts[0], parts[1], parts[-1]
        run = ":".join(parts[2:-1])
        cfg = SIZES[size]
        points = [p for p in json.load(open(path)) if p["run"] == run]
        if not points:
            sys.exit(f"no points of {run} in {path}")
        rows.append((label, size, run, cfg, points))

    print("| | lectura | HFresh: último insert y colas vacías, s | a 0.95 en t1: nuestra estimada, caliente y frío, ms | HFresh | en t2 | a 0.99 en t1 | HFresh | en t2 | a un 10 % de hoy, s | / t1 | / t2 | asentado, s | / t1 | / t2 | criterio: en la calidad de hoy (5 % y 10 %), s | cargas al asentarse, sobre hoy | ¿cumple? |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for label, size, run, cfg, points in rows:
        t1, t2 = cfg["t"]
        # The second reading first: the main one by the user's order of
        # 2026-12-01 at 16:30 (the 10 cores shared with the arrivals).
        for reading in (2, 1):
            cells = [label, {2: "2.ª (principal)", 1: "1.ª"}[reading], f"{t1} y {t2}"]
            for which, hf in (("loads95", cfg["hf95"]), ("loads99", cfg["hf99"])):
                for k, t in enumerate((t1, t2)):
                    p = at_instant(points, t, reading)
                    w, c = latency(cfg, p[which] if p else None)
                    if p and p[which] is not None:
                        lo, hi = cfg["range"]
                        mark = "" if lo <= p[which] <= hi else "*"
                        cells.append(f"{num(w)} y {num(c)}{mark}")
                    else:
                        cells.append("no llega")
                    if k == 0:
                        cells.append(f"{num(hf[0])} y {num(hf[1])}")
            good, before = within_from(points, reading)
            settled = next((p for p in points if p["label"] == "settled"), None)
            if good:
                g = clock_of(good, reading)
                text = num(g, 0) + (f" (entre {num(clock_of(before, reading), 0)} y {num(g, 0)})" if before else "")
                cells += [text, num(g / t1), num(g / t2)]
            else:
                cells += ["no llega" + (f" (a {num(clock_of(before, reading), 0)})" if before else ""), "–", "–"]
            if settled:
                s = clock_of(settled, reading)
                cells += [num(s, 0), num(s / t1), num(s / t2)]
            else:
                cells += ["sin asentar", "–", "–"]
            # The user's criterion of 2026-12-01 at 16:35: settled at today's
            # quality (5 % at 0.95, 10 % at 0.99) no later than HFresh empties
            # its queues, by the second reading.
            good, _ = within_from(points, reading, limit=10.0, limit95=5.0)
            end = settled or max(points, key=lambda p: clock_of(p, reading))
            def signed(x):
                return ("+" if x >= 0 else "") + num(x) + " %"
            over = f"{signed(end['over95'])} y {signed(end['over99'])}" if end.get("over95") is not None else "–"
            if good:
                g = clock_of(good, reading)
                cells += [num(g, 0), over, "sí" if g <= t2 else f"no: {num(g, 0)} > {t2}"]
            else:
                cells += ["no llega", over, "no"]
            print("| " + " | ".join(cells) + " |")
    # The reference: every run settled (or at its last measure) against the
    # highest and the lowest growth, and today's index of the simulation too.
    print()
    print("**Referencia, sin que decida:** cuánto varía el índice de hoy entre crecimientos del mismo código, y dónde queda cada corrida al asentarse.")
    print()
    for size in sorted({size for _, size, _, _, _ in rows}):
        name, r95, r99 = REF[size]
        print(f"- **{size}:** {name}. A 0.95, de {num(min(r95))} a {num(max(r95))} cargas "
              f"(la más alta un {num(100 * (max(r95) / min(r95) - 1), 1)} % sobre la más baja); "
              f"a 0.99, de {num(min(r99))} a {num(max(r99))} ({num(100 * (max(r99) / min(r99) - 1), 1)} %).")
    print()
    print("| | tamaño | cargas a 0.95 al asentarse | frente a la más alta | a la más baja | a 0.99 | frente a la más alta | a la más baja |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")

    def rel(x, ref):
        d = 100 * (x / ref - 1)
        return ("+" if d >= 0 else "") + num(d, 1) + " %"

    todays = {}
    for label, size, run, cfg, points in rows:
        _, r95, r99 = REF[size]
        settled = next((p for p in points if p["label"] == "settled"), None)
        end = settled or max(points, key=lambda p: p["clock2"])
        tag = "" if settled else " (sin asentar: la última medida)"
        if end.get("loads95") is None or end.get("loads99") is None:
            print(f"| {label}{tag} | {size} | no llega | – | – | – | – | – |")
            continue
        l95, l99 = end["loads95"], end["loads99"]
        print(f"| {label}{tag} | {size} | {num(l95)} | {rel(l95, max(r95))} | {rel(l95, min(r95))} | {num(l99)} | {rel(l99, max(r99))} | {rel(l99, min(r99))} |")
        if end.get("over95") is not None and size not in todays:
            todays[size] = (l95 / (1 + end["over95"] / 100), l99 / (1 + end["over99"] / 100))
    for size, (t95, t99) in sorted(todays.items()):
        _, r95, r99 = REF[size]
        print(f"| el índice de hoy en la simulación (otro arnés) | {size} | {num(t95)} | {rel(t95, max(r95))} | {rel(t95, min(r95))} | {num(t99)} | {rel(t99, max(r99))} | {rel(t99, min(r99))} |")

    print()
    for size in sorted({size for _, size, _, _, _ in rows}):
        lo, hi = SIZES[size]["range"]
        print(f"\\* {size}: la recta de latencia se ajustó entre {num(lo, 1)} y {num(hi, 1)} cargas; fuera de ese tramo es una extrapolación.")
        print()


if __name__ == "__main__":
    main()
