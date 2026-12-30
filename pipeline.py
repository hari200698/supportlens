"""Shared bounded event ingestion. A delivery carries an authoritative source generation."""
import sqlite3,json,hashlib,os,sys,shutil,uuid,time,csv,subprocess
from datetime import datetime
from pathlib import Path
from service import valid,ROOT
FIELDS='ticket stage opened updated revision handoffs reopens sla category channel priority caller team'.split()
def code(data):return json.dumps(data,separators=(',',':'),sort_keys=True,allow_nan=False)
def digest(data):return hashlib.sha256(data.encode()).hexdigest()
def normalize(line):
    try:row=json.loads(line)
    except (ValueError,TypeError):return 'unreadable'
    try:
        if set(row)!={'source','generation','data'} or type(row['generation'])!=int or not 0<=row['generation']<2**63:return 'envelope'
        src,g,d=row['source'],row['generation'],row['data']
        if not isinstance(d,dict):return 'schema'
        if src=='incident':
            if set(d)!=set(FIELDS):return 'fields'
            if not all(type(d[k])==int and d[k]>=0 for k in ['revision','handoffs','reopens','sla']) or d['sla']>1:return 'numeric'
            if any(type(d[k])!=str or not d[k] for k in FIELDS if k not in ['revision','handoffs','reopens','sla']):return 'field_type'
            if datetime.fromisoformat(d['updated'])<datetime.fromisoformat(d['opened']):return 'before_open'
            if d['stage']=='-100':return 'invalid_state'
            entity=d['ticket']
            key=code([entity,d['revision'],d['updated']])
            ts=d['updated']
        elif src=='search':
            if not valid(d):return 'search_schema'
            key=d['id'];entity=d['request'];ts=str(d['time']).zfill(20)
        else:return 'source'
        payload=code(d)
        return (src,key,g,digest(payload),entity,ts,payload)
    except (ValueError,KeyError,TypeError,OverflowError):return 'schema'

def extract():
    tmp=ROOT/'inputs.tmp'
    db=sqlite3.connect(ROOT/'sources.db')
    with tmp.open('w',encoding='utf8') as f:
        for row in db.execute('select '+','.join(FIELDS)+' from audit order by line'):
            f.write(code(dict(source='incident',generation=1,data=dict(zip(FIELDS,row))))+'\n')
        for filename in ['replay.jsonl','manual.jsonl']:
            p=ROOT/filename
            if p.exists():
                with p.open(encoding='utf8') as source:
                    for line in source:
                        f.write('{"source":"search","generation":1,"data":'+line.strip()+'}\n')
    db.close()
    tmp.replace(ROOT/'inputs.jsonl')

def init(db):
    db.executescript("""
    create table if not exists versions(src text,k text,g integer,h text,entity text,ts text,payload text,primary key(src,k,g)) without rowid;
    create table if not exists current_events(src text,k text,g integer,h text,entity text,ts text,payload text,primary key(src,k)) without rowid;
    create index if not exists entities on current_events(src,entity,ts);
    create table if not exists exceptions(run text,line integer,reason text,fingerprint text);
    create table if not exists late(run text,src text,k text,entity text,ts text);
    create table if not exists runs(run text,totals text);
    drop table if exists changed;
    create table changed(src text,entity text,primary key(src,entity));
    create temp table incoming(src text,k text,g integer,h text,entity text,ts text,payload text,line integer);
    """)
def apply(db,lines,run,kill=False,prepared=False):
    init(db)
    total=0
    for line in lines:
        if prepared:event,h,n=line
        else:event,h,n=normalize(line),digest(line),1
        total+=n
        if isinstance(event,str):
            db.executemany('insert into exceptions values(?,?,?,?)',((run,total-i,event,h) for i in range(n)))
        else:
            db.execute('insert into incoming values(?,?,?,?,?,?,?,?)',(*event,total))
            if n>1:
                db.executemany('insert into incoming values(?,?,?,?,?,?,?,?)',((*event,total-i) for i in range(1,n)))
        if kill and total>=100:os._exit(71)
    db.executescript("""
    create index inc on incoming(src,k,g);
    create temp table bad as select src,k,g from incoming group by src,k,g having count(distinct h)>1
    union select i.src,i.k,i.g from incoming i join versions v using(src,k,g) where i.h<>v.h;
    create unique index bkey on bad(src,k,g);
    """)
    db.execute("insert into exceptions select ?,line,'generation_conflict',h from incoming join bad using(src,k,g)",(run,))
    db.executescript("""
    create temp table fresh as select i.* from incoming i
      left join bad b using(src,k,g) left join versions v using(src,k,g)
      where b.k is null and v.k is null group by i.src,i.k,i.g;
    create temp table winners as select * from (
    select f.*,row_number() over(partition by f.src,f.k order by f.g desc) as rn
    from fresh f left join current_events c using(src,k) where c.k is null or f.g>c.g) where rn=1;
    insert into changed select distinct src,entity from winners;
    insert or ignore into changed select c.src,c.entity from current_events c join winners w using(src,k);
    """)
    db.execute("""insert into late select ?,w.src,w.k,w.entity,w.ts from winners w
     where not exists(select 1 from current_events c where c.src=w.src and c.k=w.k)
     and exists(select 1 from current_events c where c.src=w.src and c.entity=w.entity and c.ts>w.ts)""",(run,))
    scalar=lambda q:db.execute(q).fetchone()[0]
    published=scalar('select count(*) from winners')
    fresh=scalar('select count(*) from fresh')
    duplicates=scalar('select count(*) from incoming i left join bad b using(src,k,g) where b.k is null')-fresh
    replaced=scalar('select count(*) from winners join current_events using(src,k)')
    db.executescript("""
    insert into versions select src,k,g,h,entity,ts,payload from fresh;
    insert or replace into current_events select src,k,g,h,entity,ts,payload from winners;
    """)
    rejected,unreadable=db.execute("select count(*),coalesce(sum(reason='unreadable'),0) from exceptions where run=?",(run,)).fetchone()
    stats=dict(lines=total,published=published,duplicates=duplicates,superseded=fresh-published,
        quarantine=rejected-unreadable,unreadable=unreadable,prior_replaced=replaced,
        current=scalar('select count(*) from current_events'),affected=scalar('select count(*) from changed'),
        late=db.execute('select count(*) from late where run=?',(run,)).fetchone()[0])
    if total!=published+duplicates+fresh-published+rejected or not stats['current']:raise ValueError('conservation')
    db.execute('insert into runs values(?,?)',(run,code(stats)))
    db.commit()
    return stats

def active(root=ROOT):
    return root/(root/'CURRENT').read_text() if (root/'CURRENT').exists() else None

def publish(path,root=ROOT,kill=False,models=False):
    run=uuid.uuid4().hex
    stage=root/run
    stage.mkdir()
    old=active(root)
    if old:
        for name in ('events.db','warehouse.duckdb'):
            if (old/name).exists():shutil.copyfile(old/name,stage/name)
    db=sqlite3.connect(stage/'events.db')
    try:
        from bounded import process
        stats=apply(db,process(path),run,kill,prepared=True)
        if db.execute('pragma quick_check').fetchone()[0]!='ok': raise ValueError('invalid snapshot')
        if models:
            import marts
            marts.build(db,stage)
    finally:db.close()
    (stage/'receipt.json').write_text(json.dumps(stats,indent=2))
    pointer=root/(run+'.tmp')
    pointer.write_text(run)
    os.replace(pointer,root/'CURRENT')
    print(stats,flush=True)
    return stage
if __name__=='__main__':
    if '--delta' in sys.argv:path=Path(sys.argv[sys.argv.index('--delta')+1])
    else:
        extract()
        path=ROOT/'inputs.jsonl'
    publish(path,kill='--kill' in sys.argv,models=True)
