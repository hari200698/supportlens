import tempfile,time,json,sqlite3,duckdb
from pathlib import Path
from pipeline import ROOT,active,publish
if __name__=='__main__':
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        start=time.perf_counter()
        out=publish(ROOT/'inputs.jsonl',Path(tmp),models=True)
        db=sqlite3.connect(out/'events.db')
        db.execute('attach database ? as baseline',[str(active()/'events.db')])
        for a,b in [('main','baseline'),('baseline','main')]:
            if db.execute(f'select * from {a}.current_events except select * from {b}.current_events limit 1').fetchone():raise ValueError('event drift')
        db.close()
        with duckdb.connect(str(out/'warehouse.duckdb')) as d:
            result=d.execute("""select count(*),count(distinct ticket),sum(minutes_away),median(minutes_away) from loops""").fetchone()
            top=d.execute("""select origin,via,count(*),count(distinct ticket),sum(minutes_away) from loops group by 1,2 order by 3 desc,1,2 limit 10""").fetchall()
        receipt=json.loads((out/'receipt.json').read_text())
        receipt.update(seconds=time.perf_counter()-start,baseline_diff=0,loops=result,top=top)
        Path('evidence/full.json').write_text(json.dumps(receipt,indent=2))
        import shutil
        for name in ['support.html','search.html','health.html','metrics.json','receipt.json']:
            shutil.copyfile(out/name,Path('evidence',name))
