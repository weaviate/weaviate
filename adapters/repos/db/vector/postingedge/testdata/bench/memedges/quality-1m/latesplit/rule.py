# rule.py: the rule of the late split, as the user gave it on 7 December and
# as it is pre-registered. The late split stays off by default if (1) on
# wiki-dpr the loads at recall 0.99 without it (PE_NO_LATE_SPLIT=1, three
# draws) are nearer to those of the arm with the step 2 off (the three draws
# of the reference of today and the three of tonight, added up) than to those
# of the whole step 2 (the three draws of today), and (2) without it at least
# half of the gain of inserts a second of the whole step 2 (measured today,
# each set against its own arm off: +12.8 % and +6.4 %) is kept in both sets
# (tonight's pairs, each against its own arm off).
import json, os
MD = '/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag'
T = MD + '/tenm'
def res(d):
    return json.load(open(os.path.join(d, 'result.json')))
def figs(d):
    r = res(d)
    p = r['inproc']['settled']['points']
    at = {}
    for t in p['tried']:
        at.setdefault(t['value'], t['recall'])
    pts = {x.get('target'): x for x in p['points']}
    return [at[20], at[40], at[160], pts[0.95]['loads'], pts[0.99]['loads']]
def mean(xs):
    return sum(xs) / len(xs)
arms = {
    'off, today (the reference, no steps)': [T + '/q-wd-base-%d' % i for i in (1, 2, 3)],
    'off, tonight': [T + '/q-wd-off-%d' % i for i in (1, 2, 3)],
    'without the late split': [T + '/q-wd-nosplit-%d' % i for i in (1, 2, 3)],
    'the whole step 2, today': [T + '/q-wd-step2-%d' % i for i in (1, 2, 3)],
}
rows = {}
for name, dirs in arms.items():
    rows[name] = [figs(d) for d in dirs]
    for d, f in zip(dirs, rows[name]):
        print('%-38s %-16s %.4f %.4f %.4f  %6.2f %6.2f' % (name, os.path.basename(d), *f))
print()
FIG = ['recall ef 20', 'recall ef 40', 'recall ef 160', 'loads at 0.95', 'loads at 0.99']
groups = {
    'off, the six': rows['off, today (the reference, no steps)'] + rows['off, tonight'],
    'off, tonight alone': rows['off, tonight'],
    'without the late split': rows['without the late split'],
    'the whole step 2': rows['the whole step 2, today'],
}
for name, rs in groups.items():
    cols = list(zip(*rs))
    print('%-24s' % name + '  '.join(('%.4f' if i < 3 else '%.2f') % mean(c) + ' (' + (('%.4f' if i < 3 else '%.2f') % min(c)) + ' to ' + (('%.4f' if i < 3 else '%.2f') % max(c)) + ')' for i, c in enumerate(cols)))
def l99(name):
    return mean([r[4] for r in groups[name]])
b, c = l99('without the late split'), l99('the whole step 2')
print()
verdict1 = {}
for off in ('off, the six', 'off, tonight alone'):
    a = l99(off)
    verdict1[off] = abs(b - a) < abs(b - c)
    print('loads at 0.99: %s %.2f, without the late split %.2f, the whole step 2 %.2f: |b-a| %.2f, |b-c| %.2f -> %s' % (
        off, a, b, c, abs(b - a), abs(b - c), 'nearer to off' if verdict1[off] else 'NOT nearer to off'))
gain = {'db': 12.8, 'wd': 6.4}
ok2 = True
for s, base in (('db', MD), ('wd', T)):
    off = res(base + '/ls-%s-off' % s)['insertsPerSecond']
    ns = res(base + '/ls-%s-nosplit' % s)['insertsPerSecond']
    g = 100 * (ns / off - 1)
    kept = g >= gain[s] / 2
    ok2 = ok2 and kept
    print('%s: off %.1f, without the late split %.1f inserts a second: %+.1f %%; the whole step 2 gave %+.1f %% today; half is %.1f %% -> %s' % (
        s, off, ns, g, gain[s], gain[s] / 2, 'kept' if kept else 'NOT kept'))
print()
print('THE RULE (the six draws of off decide): the late split is %s by default' % ('OFF' if verdict1['off, the six'] and ok2 else 'ON (the whole step 2 stays)'))
if verdict1['off, the six'] != verdict1['off, tonight alone']:
    print('NOTE: with the three draws of tonight alone the first condition reads the other way')
