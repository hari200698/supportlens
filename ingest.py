"""Read only the two named CSV members. No repository code is extracted."""
import csv,io,zipfile,sqlite3,hashlib,json,os
from datetime import datetime
from pathlib import Path
from functools import lru_cache
ROOT=Path('real')
ARCHIVES={'uci':('incident+management+process+enriched+event+log.zip','incident_event_log.csv'),
          'msqa':('Microsoft-Q-A-MSQA--main.zip','Microsoft-Q-A-MSQA--main/data/msqa-32k.csv')}
@lru_cache(None)
def stamp(s):
    return None if s in ('?','') else datetime.strptime(s,'%d/%m/%Y %H:%M').isoformat(' ')
def source(name,manifest):
    filename,member=ARCHIVES[name]
    path=Path('inputs')/filename
    if not path.exists(): path=Path.home()/'Downloads'/filename
    with zipfile.ZipFile(path) as z,z.open(member) as raw:
        manifest[name]={'member':member,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
        csv.field_size_limit(2000000)
        yield from csv.DictReader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline=''))

def build():
    ROOT.mkdir(exist_ok=True)
    manifest={}
    tmp=ROOT/'sources.stage'
    tmp.unlink(missing_ok=True)
    db=sqlite3.connect(tmp)
    db.executescript("""
    create table audit(line integer primary key,ticket text,stage text,opened text,updated text,
      revision int,handoffs int,reopens int,sla int,category text,channel text,priority text,
      resolved text,closed text,caller text,team text,digest text);
    create virtual table kb using fts5(qid UNINDEXED,aid UNINDEXED,title,question,answer UNINDEXED,url UNINDEXED,tokenize='porter unicode61');
    """)
    for line,r in enumerate(source('uci',manifest),1):
        db.execute('insert into audit values('+','.join('?'*17)+')',
          (line,r['number'],r['incident_state'],stamp(r['opened_at']),stamp(r['sys_updated_at']),
           int(r['sys_mod_count']),int(r['reassignment_count']),int(r['reopen_count']),
           {'true':1,'false':0}[r['made_sla'].lower()],r['category'],r['contact_type'],r['priority'],
           stamp(r['resolved_at']),stamp(r['closed_at']),r['caller_id'],r['assignment_group'],
           hashlib.sha256(json.dumps(r,sort_keys=True).encode()).hexdigest()))
    manifest['uci']['rows']=line
    for line,r in enumerate(source('msqa',manifest),1):
        q=r['QuestionText'].strip()
        a=(r['ProcessedAnswerText'] or r['AnswerText']).strip()
        if not q or not a: continue
        db.execute('insert into kb values(?,?,?,?,?,?)',(r['QuestionId'],r['AnswerId'],q.splitlines()[0],q,a,r['Url']))
    manifest['msqa']['rows']=line
    manifest['msqa']['indexed']=db.execute('select count(*) from kb').fetchone()[0]
    db.executescript('create index timeline on audit(ticket,updated,revision); create index hashes on audit(digest);')
    db.commit()
    db.close()
    os.replace(tmp,ROOT/'sources.db')
    (ROOT/'manifest.json').write_text(json.dumps(manifest,indent=2))
    print(manifest)
if __name__=='__main__': build()
