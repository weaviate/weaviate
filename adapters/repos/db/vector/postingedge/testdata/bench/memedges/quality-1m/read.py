# read.py <run dir> ...: the session of quality alone. Of every run: the limit
# of sources its inserts searched with, the recall at ef 20, 40 and 160 and
# the loads at recall 0.95 and 0.99; by arm, the mean and the range of each;
# and the user's rule: a limit is valid if its mean is within the range of
# the arm with no limit in the five figures.
import json, os, sys
FIG=['recall ef 20','recall ef 40','recall ef 160','loads at 0.95','loads at 0.99']
arms={}
for d in sys.argv[1:]:
    r=json.load(open(os.path.join(d,'result.json')))
    src=r.get('extra',{}).get('insertSources')
    arm='none' if src is not None and src<0 else str(src)
    p=r['inproc']['settled']['points']
    at={}
    for t in p['tried']:
        at.setdefault(t['value'],t['recall'])
    pts={e.get('target'):e for e in p['points']}
    row=[at[20],at[40],at[160],pts[0.95]['loads'],pts[0.99]['loads']]
    assert pts[0.95]['reached'] and pts[0.99]['reached'], d
    arms.setdefault(arm,[]).append((os.path.basename(d.rstrip('/')),row,r.get('phantoms'),r.get('insertsPerSecond')))
    print('%-14s arm %-4s  %.4f %.4f %.4f  %6.2f %6.2f  phantoms %s  (ef of 0.95: %s, of 0.99: %s)'%(os.path.basename(d.rstrip('/')),arm,*row,r.get('phantoms'),pts[0.95]['value'],pts[0.99]['value']))
print()
stat={}
for arm,runs in arms.items():
    cols=list(zip(*[row for _,row,_,_ in runs]))
    stat[arm]=[(sum(c)/len(c),min(c),max(c)) for c in cols]
    print('arm %-4s, %d draws:'%(arm,len(runs)))
    for name,(mean,lo,hi) in zip(FIG,stat[arm]):
        fmt='%.4f' if name.startswith('recall') else '%.2f'
        print(('  %-14s mean '+fmt+', range '+fmt+' to '+fmt)%(name,mean,lo,hi))
if 'none' in stat:
    print()
    for arm in stat:
        if arm=='none': continue
        ok=[]
        for name,(mean,_,_),(_,lo,hi) in zip(FIG,stat[arm],stat['none']):
            ok.append(lo<=mean<=hi)
            print('  limit %-3s %-14s mean %s the range of no limit'%(arm,name,'within' if ok[-1] else 'OUTSIDE'))
        print('limit %s: %s'%(arm,'VALID' if all(ok) else 'not valid (%d of 5 within)'%sum(ok)))
