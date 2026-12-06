# Time and search clocks by million of vectors of a 10M run, from the samples
# of result.json (one a second) and memsplit.tsv; the disk traffic of the
# whole disk by the same stretches, from iostat.txt when the run has it.
import json, os, sys

def cross(xs, ys, x):
    for i in range(1, len(xs)):
        if xs[i] >= x:
            x0, x1 = xs[i-1], xs[i]
            f = 0.0 if x1 == x0 else (x - x0) / (x1 - x0)
            return ys[i-1] + f * (ys[i] - ys[i-1])
    return ys[-1]

def run(path):
    d = json.load(open(os.path.join(path, 'result.json')))
    s = d['samples']
    secs = [0.0] + [x['s'] for x in s]
    ins = [d['base']] + [x['inserted'] for x in s]
    end = d['insertSeconds']
    secs.append(end); ins.append(d['vectors'] if d['vectors'] else 10000000)
    marks = [cross(ins, secs, m * 1000000) for m in range(1, 10)] + [end]
    out = {'times': [marks[0]] + [marks[i] - marks[i-1] for i in range(1, 10)], 'marks': marks}
    ms = os.path.join(path, 'memsplit.tsv')
    if os.path.exists(ms):
        rows = [l.rstrip('\n').split('\t') for l in open(ms)]
        h = rows[0]; rows = [r for r in rows[1:] if len(r) == len(h)]
        col = lambda n: [float(r[h.index(n)]) for r in rows]
        done, loads, ns = col('done'), col('searchLoads'), col('searchNs')
        inserted = col('inserted')
        per = []
        prev = (0.0, 0.0, 0.0)
        for m in range(1, 11):
            x = m * 1000000
            cur = (cross(done, loads, x), cross(done, ns, x), cross(done, inserted, x))
            dl, dn, di = cur[0] - prev[0], cur[1] - prev[1], cur[2] - prev[2]
            per.append((dn / dl / 1000.0, dl / di, dn / di / 1e6))
            prev = cur
        out['search'] = per
    io = os.path.join(path, 'iostat.txt')
    if os.path.exists(io):
        pts = []
        for l in open(io):
            p = l.split()
            if len(p) >= 4:
                try: pts.append((float(p[0]), float(p[3]), float(p[2])))
                except ValueError: pass
        t0 = pts[0][0] - 10
        per = []
        lo = 0.0
        for hi in marks:
            sel = [x for x in pts if lo < x[0] - t0 <= hi]
            per.append((sum(x[1] for x in sel) / max(1, len(sel)), sum(x[2] for x in sel) / max(1, len(sel))))
            lo = hi
        out['io'] = per
    return out

if __name__ == '__main__':
    res = [(p.rstrip('/').split('/')[-1], run(p)) for p in sys.argv[1:]]
    for name, r in res:
        print('==', name, 'load', '%.1f' % r['marks'][-1])
        for i in range(10):
            line = '  %2dM  %7.1f s' % (i + 1, r['times'][i])
            if 'search' in r:
                line += '  | %.1f us a posting, %.2f loads, %.2f ms an insert' % r['search'][i]
            if 'io' in r:
                line += '  | disk %.1f MB/s, %.0f tps' % r['io'][i]
            print(line)
    if len(res) == 2:
        a, b = res[0][1], res[1][1]
        print('== ratio of the first to the second')
        for i in range(10):
            print('  %2dM  %+.1f %%' % (i + 1, 100 * (a['times'][i] / b['times'][i] - 1)))
        print('  all  %+.1f %%' % (100 * (a['marks'][-1] / b['marks'][-1] - 1)))
