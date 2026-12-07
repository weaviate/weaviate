# fixed-ef.py <base run dir> <step1 run dir>: the two arms at the ef values
# both tried, the phantoms, and the answers that differ at the reopen.
import json, sys
out={}
for arm,d in (('base',sys.argv[1]),('step1',sys.argv[2])):
    r=json.load(open(d+'/result.json'))
    p=r['inproc']['settled']['points']
    out[arm]={t['value']:(t.get('recall'),t.get('loads')) for t in p['tried']}
    dr=r['inproc'].get('dumpReopen') or {}
    print(arm,'phantoms',r.get('phantoms'),'| differ at the reopen',dr.get('differ'),'of',dr.get('queries'))
efs=sorted(set(out['base'])&set(out['step1']))
print('ef : base recall, loads | step1 recall, loads')
for ef in efs:
    b,s=out['base'][ef],out['step1'][ef]
    print(ef, ': %.4f %.2f | %.4f %.2f | recall %+.4f, loads %+.1f %%'%(b[0],b[1],s[0],s[1],s[0]-b[0],100*(s[1]/b[1]-1)))
print('only base:',sorted(set(out['base'])-set(out['step1'])),'only step1:',sorted(set(out['step1'])-set(out['base'])))
