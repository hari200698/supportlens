"""Run from SupportLensV2. Only anonymized incident projections and automated traces leave the machine."""
from pathlib import Path
import json,zipfile,hashlib,sys,sqlite3
root=Path('real')
project=Path('cloud')
sys.path.insert(0,str(Path.cwd()))
from pipeline import normalize,active
source=Path('pipeline.py').read_text()
service=Path('service.py').read_text()
lib='import hashlib,re,math,json\nfrom datetime import datetime\n'+service[service.index('KINDS='):service.index('class App:')]+source[source.index('FIELDS='):source.index('def extract')]
rows=[]
expected=[]
db=sqlite3.connect(active()/'events.db')
with open(root/'inputs.jsonl',encoding='utf8') as f:
    for text in f:
        r=json.loads(text)
        d=r['data']
        if r['source']=='search' and d['traffic']!='replay':continue
        if r['source']=='incident':
            # Keep full ticket histories in the verification subset, plus all known rejects.
            if int(d['ticket'][3:])>3000 and not isinstance(normalize(text),str):continue
            d['caller']='redacted'
        line=json.dumps(r,separators=(',',':'),sort_keys=True)
        event=normalize(line)
        if isinstance(event,str):
            key=hashlib.sha256(line.encode()).hexdigest()
            expected.append([r['source'],key,event,key])
        else:
            src,k,g,h,entity,ts,p=event
            original=db.execute('select payload from current_events where src=? and k=?',(src,k)).fetchone()
            if not original:raise ValueError(k)
            local=json.loads(original[0])
            if src=='incident':local['caller']='redacted'
            if local!=d:raise ValueError(k)
            expected.append([src,k,'ok',h])
        rows.append(line)
print(len(rows),len(set(map(tuple,expected))))
assert len(set(map(tuple,expected)))==len(rows)
with zipfile.ZipFile('../work/lenspilot.zip','w',zipfile.ZIP_DEFLATED) as z:
    z.writestr('records.jsonl','\n'.join(rows))
    z.writestr('expected.json',json.dumps(expected))
    z.writestr('contracts.py',lib)
    for p in ['runner.py','control.py','setup.py','lifecycle.py','test_monitor.py','trial.sh']:z.write(project/p,p)
