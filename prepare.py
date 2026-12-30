"""Deterministic, disjoint replay queries. Build from verified public archives."""
from ingest import ROOT,source,build
import ast,sqlite3,hashlib,json,collections,os
def norm(s):return ' '.join(s.casefold().split())
def digest(s):return hashlib.sha256(s.encode()).hexdigest()
def prepare():
    build()
    db=sqlite3.connect(ROOT/'sources.db')
    db.executescript('create table hold(qid text primary key, query text,topic text);')
    data=[]
    for r in source('msqa',{}):
        q=r['QuestionText'].strip()
        tag=ast.literal_eval(r['Tags'] or '[]')
        topic=('Azure' if r['IsAzure']=='True' else 'M365' if r['IsM365']=='True' else 'Other' if tag else 'Unknown')
        data.append((r['QuestionId'],q,topic))
    counts=collections.Counter(norm(q) for _,q,_ in data)
    titles=collections.Counter(norm(q.splitlines()[0]) for _,q,_ in data)
    pool=[(i,q,t) for i,q,t in data if counts[norm(q)]==1 and titles[norm(q.splitlines()[0])]==1]
    held=sorted(pool,key=lambda x:digest(x[0]))[:3000]
    db.executemany('insert into hold values(?,?,?)',held)
    db.execute('delete from kb where qid in (select qid from hold)')
    db.commit()
    verify(db)
    db.close()
def verify(db):
    ids=set()
    texts=set()
    titles=set()
    for i,q in db.execute('select qid,question from kb'):
        ids.add(i);texts.add(norm(q));titles.add(norm(q.splitlines()[0]))
    held=db.execute('select qid,query from hold').fetchall()
    if len(held)!=3000 or len(ids)!=29236 or any(i in ids or norm(q) in texts or norm(q.splitlines()[0]) in titles for i,q in held):
        raise ValueError('Index contamination or source drift')
    print('Verified 3000 held out, 29236 indexed')
if __name__=='__main__':prepare()
