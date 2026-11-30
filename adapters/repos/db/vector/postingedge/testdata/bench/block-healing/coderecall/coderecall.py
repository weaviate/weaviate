"""The reader of TestSimCodeRecall (bench-report.md, the pre-registration of
the 30th: of the 16 nearest by exact distance among the candidates of a
crossing, how many fall among the first 32 by code). Usage:

    python3 -I -B coderecall.py <result.json> [--size 1M] [--decides]

With --decides it says what the rule of the user gives at that size, as
amended before the look was compiled: the four arms if the mean share over
the first four blocks with K = 32 is 0.94 or more; if not, the smallest K of
the list that reaches it, and the intermediate alternative (the first K by
code of each block, read exact on settling) with its recall and reads.
"""

import json
import sys

THRESHOLD = 0.94
NAMES = {
    'fourBlocks': 'sus cuatro primeros bloques (su posting y los 60 más cercanos): decide',
    'block': 'el bloque de su semilla (16 postings), todos los candidatos',
    'blockOutside': 'el mismo bloque, sin los de su posting',
}


def num(x, places=4):
    s = f'{x:.{places}f}'
    return s.replace('-', '−')


def thousands(n):
    return f'{n:,}'.replace(',', ' ')


def fine_k(ranks, vectors, top):
    """The smallest K, from 1, at which the mean share reaches THRESHOLD,
    from the histogram of places (exact, as every vector has top nearest)."""
    total, seen = top * vectors, 0
    for k, c in enumerate(ranks):
        seen += c
        if seen / total >= THRESHOLD:
            return k + 1
    return None


def main(argv):
    path = argv[1]
    size = argv[argv.index('--size') + 1] if '--size' in argv else '?'
    d = json.load(open(path))
    ks = d['ks']
    top = d['top']
    print(f"**{size}: {thousands(d['aliveVectors'])} vectores vivos en {thousands(d['livePostings'])} postings; "
          f"muestra de {thousands(d['sample'])}, código de {d['codeWords']} palabras ({64 * d['codeWords']} bits con su "
          f"cabecera), {d['dims']} dimensiones. {d['cpuUserSeconds']:.0f} s de CPU, {d['seconds']:.0f} s en todo.**")
    print()
    head = ' | '.join(f'K = {k}' for k in ks)
    print(f'| candidatos | vectores | por vector | {head} | K que llega a {THRESHOLD:.2f} |')
    print('| --- | --- | --- | ' + ' | '.join('---' for _ in ks) + ' | --- |')
    for s in d['sets']:
        cells = ' | '.join(f"{num(s['share'][str(k)])} ({num(s['p10'][str(k)], 2)})" for k in ks)
        fk = fine_k(s['ranks'], s['vectors'], top)
        print(f"| {NAMES.get(s['name'], s['name'])} | {thousands(s['vectors'])} | {thousands(round(s['candidatesAVector']))} | "
              f"{cells} | {fk if fk is not None else 'ninguno'} |")
    print()
    print(f'Cada celda: la media sobre la muestra de la fracción de sus {top} más cercanos por distancia exacta que '
          f'cae entre los K primeros por código, y entre paréntesis el percentil 10 por vector. La última columna, '
          f'el menor K, de uno en uno, con el que la media llega a {THRESHOLD:.2f}, del histograma de puestos.')
    four = next(s for s in d['sets'] if s['name'] == 'fourBlocks')
    if four.get('perBlockShare'):
        print()
        print('**La alternativa intermedia:** guardar los K primeros por código de cada uno de los cuatro bloques y '
              'leerlos exactos al asentarse. De los 16 más cercanos por distancia exacta de los cuatro bloques, cuántos '
              'caen entre los K primeros por código de su propio bloque.')
        print()
        print('| K por bloque | lecturas por reciente al asentarse | recall | percentil 10 |')
        print('| --- | --- | --- | --- |')
        for k in ks:
            if str(k) in four['perBlockShare']:
                print(f"| {k} | {thousands(4 * k)} | {num(four['perBlockShare'][str(k)])} | {num(four['perBlockP10'][str(k)], 2)} |")
        fk = fine_k(four['perBlockRanks'], four['vectors'], top)
        print()
        print(f'El menor K por bloque, de uno en uno, con el que la media llega a {THRESHOLD:.2f}: '
              f'{fk if fk is not None else "ninguno"}' + (f', {thousands(4 * fk)} lecturas por reciente.' if fk else '.'))
    if '--decides' in argv:
        share32 = four['share']['32']
        print()
        if share32 >= THRESHOLD:
            print(f'**Por la regla del usuario, enmendada: con K = 32 sobre los cuatro bloques se recupera '
                  f'{num(share32)} de media, 0.94 o más: corren los cuatro brazos.**')
        else:
            reach = [k for k in ks if four['share'][str(k)] >= THRESHOLD]
            first = (f'El menor K de la lista que llega es {reach[0]}.' if reach else 'Ningún K de la lista llega.')
            print(f'**Por la regla del usuario, enmendada: con K = 32 sobre los cuatro bloques se recupera '
                  f'{num(share32)} de media, por debajo de 0.94. {first} La alternativa intermedia, con 32 por '
                  f'bloque y 128 lecturas por reciente: {num(four["perBlockShare"]["32"])}.**')


if __name__ == '__main__':
    main(sys.argv)
