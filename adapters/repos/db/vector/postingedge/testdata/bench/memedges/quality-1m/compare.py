# compare.py --ref <run dir>... --arm <run dir>...: quality alone, an arm
# against a reference arm. Of every run: the recall at ef 20, 40 and 160 and
# the loads at recall 0.95 and 0.99; of each group, the mean and the range;
# and the rule: the arm is valid if its five means are within the range of
# the reference arm.
import json, os, sys
FIG=['recall ef 20','recall ef 40','recall ef 160','loads at 0.95','loads at 0.99']
groups={'ref':[],'arm':[]}
cur=None
for a in sys.argv[1:]:
    if a in('--ref','--arm'):
        cur=a[2:]; continue
    groups[cur].append(a)
def row(d):
    r=json.load(open(os.path.join(d,'result.json')))
    p=r['inproc']['settled']['points']
    at={}
    for t in p['tried']:
        at.setdefault(t['value'],t['recall'])
    pts={e.get('target'):e for e in p['points']}
    assert pts[0.95]['reached'] and pts[0.99]['reached'], d
    return [at[20],at[40],at[160],pts[0.95]['loads'],pts[0.99]['loads']],r
stat={}
for g in('ref','arm'):
    rows=[]
    for d in groups[g]:
        fig,r=row(d)
        rows.append(fig)
        print('%-4s %-16s sources %-3s  %.4f %.4f %.4f  %6.2f %6.2f  phantoms %s'%(g,os.path.basename(d.rstrip('/')),r.get('extra',{}).get('insertSources'),*fig,r.get('phantoms')))
    cols=list(zip(*rows))
    stat[g]=[(sum(c)/len(c),min(c),max(c)) for c in cols]
print()
ok=[]
for name,(mean,lo,hi),(rmean,rlo,rhi) in zip(FIG,stat['arm'],stat['ref']):
    fmt='%.4f' if name.startswith('recall') else '%.2f'
    inside=rlo<=mean<=rhi
    ok.append(inside)
    print(('%-14s arm mean '+fmt+' ('+fmt+' to '+fmt+')   ref mean '+fmt+' ('+fmt+' to '+fmt+')   %s')%(name,mean,lo,hi,rmean,rlo,rhi,'within' if inside else 'OUTSIDE'))
print('the arm is %s'%('VALID' if all(ok) else 'not valid (%d of 5 within)'%sum(ok)))
