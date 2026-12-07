# read.py <run dir> ...: the measure of speed of step 2 of the windows. Of
# every run: inserts a second, the plans a batch, the phases of a batch, the
# time with the index held for writing a plan and the time of the delivery,
# the callers stalled at the entry by phase, the clock of a plan, the CPU a
# vector, the splits, and, for the record, the recall and the loads.
import json, os, sys
def find(o, key):
    if isinstance(o, dict):
        if key in o: return o[key]
        for v in o.values():
            r = find(v, key)
            if r is not None: return r
    return None
for d in sys.argv[1:]:
    r = json.load(open(os.path.join(d, 'result.json')))
    e = r['extra']; c = e['batchClocks']
    plans = c.get('plans') or r.get('timedVectors') or r['vectors']
    b = c['batches']; ph = c['phaseNs']; ew = c['enterWaitNs']; aw = c['appliedWaitNs']
    print('== %s  late delivery %s, late split %s, sources %s, vectors %s, phantoms %s' % (
        os.path.basename(d.rstrip('/')), e.get('lateDelivery'), e.get('lateSplit'), e.get('insertSources'),
        r.get('vectors'), r.get('phantoms')))
    print('   inserts/s %.1f   cpu ms/vector %.3f   plan clock %.0f us   plans %d in %d batches (%.1f a batch)' % (
        r['insertsPerSecond'], r.get('cpuMsPerVector') or 0, c['plansNs'] / plans / 1e3, plans, b, plans / b))
    print('   a batch, ms: gathers %.2f  drains %.2f  applies %.2f   (phases, s: %.1f %.1f %.1f)' % (
        ph[0] / b / 1e6, ph[1] / b / 1e6, ph[2] / b / 1e6, ph[0] / 1e9, ph[1] / 1e9, ph[2] / 1e9))
    print('   index held for writing: %.1f us a plan (%.1f s)   delivery: %.1f us a plan (%.1f s, %s deliveries)' % (
        c.get('heldNs', 0) / plans / 1e3, c.get('heldNs', 0) / 1e9, c.get('deliverNs', 0) / plans / 1e3,
        c.get('deliverNs', 0) / 1e9, c.get('deliveries')))
    print('   callers stalled at the entry, caller-s: gathers %.0f  drains %.0f  applies %.0f   waiting applied: %.0f %.0f %.0f' % (
        ew[0] / 1e9, ew[1] / 1e9, ew[2] / 1e9, aw[0] / 1e9, aw[1] / 1e9, aw[2] / 1e9))
    print('   splits %s  failed %s  late %s  abandoned %s  reread at publication %s' % (
        find(r, 'splits'), find(r, 'splitsFailed'), find(r, 'splitsLate'), find(r, 'splitsLateAbandoned'),
        find(r, 'splitLateReread')))
    p = r['inproc']['settled']['points']
    at = {}
    for t in p['tried']:
        at.setdefault(t['value'], t['recall'])
    pts = {x.get('target'): x for x in p['points']}
    print('   recall ef 20/40/160: %s %s %s   loads at 0.95: %s (ef %s)  at 0.99: %s (ef %s)' % (
        at.get(20), at.get(40), at.get(160), pts[0.95]['loads'], pts[0.95]['value'], pts[0.99]['loads'], pts[0.99]['value']))
