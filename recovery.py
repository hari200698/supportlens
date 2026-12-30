"""Isolated correction, late arrival, process-death and incremental/full parity test."""
import subprocess,sys,sqlite3,shutil,json,tempfile,time
from pathlib import Path
from pipeline import ROOT,active,publish,code

def verify():
    import duckdb
    with tempfile.TemporaryDirectory(dir=ROOT) as folder:
        root=Path(folder)
        baseline=active()
        shutil.copytree(baseline,root/'base')
        (root/'CURRENT').write_text('base')
        source=ROOT/'inputs.jsonl'
        with source.open() as f:records=[json.loads(next(f)) for _ in range(120)]
        original=records[0]
        correction=json.loads(code(original))
        correction['generation']=2
        correction['data']['handoffs']=12
        late=json.loads(code(original))
        late['data']['revision']=9988
        late['data']['updated']='2016-02-29 02:00:00'
        late['data']['stage']='Awaiting User Info'
        delta=root/'delta.jsonl'
        delta.write_text(''.join(code(x)+'\n' for x in records+[correction,late,original]),encoding='utf8')
        cmd="import sys,pathlib,pipeline; p=pathlib.Path(sys.argv[1]);pipeline.publish(p/'delta.jsonl',p,kill=True)"
        killed=subprocess.run([sys.executable,'-c',cmd,str(root)])
        if killed.returncode!=71 or active(root)!=root/'base':raise RuntimeError('Publication failure')
        start=time.perf_counter()
        updated=publish(delta,root,models=True)
        elapsed=time.perf_counter()-start
        stats=json.loads((updated/'receipt.json').read_text())
        if (stats['affected'],stats['late'],stats['prior_replaced'])!=(1,1,1):raise ValueError(stats)
        clean=root/'clean'
        clean.mkdir()
        with (clean/'source').open('wb') as f,source.open('rb') as src:
            shutil.copyfileobj(src,f)
            f.write(delta.read_bytes())
        start=time.perf_counter()
        full=publish(clean/'source',clean,models=True)
        fulltime=time.perf_counter()-start
        def compare(db,other,tables,engine):
            path=(other/engine).resolve().as_posix().replace("'","''")
            db.execute("attach '"+path+"' as ref")
            for table in tables:
                for a,b in [(table,'ref.'+table),('ref.'+table,table)]:
                    op='except all' if engine.endswith('duckdb') else 'except'
                    if db.execute(f'select * from {a} {op} select * from {b} limit 1').fetchone():raise ValueError(table)
            db.close()
        compare(sqlite3.connect(updated/'events.db'),full,['current_events','versions'],'events.db')
        compare(duckdb.connect(str(updated/'warehouse.duckdb')),full,['cases','transitions','handoffs','requests','topic_daily','loops'],'warehouse.duckdb')
        result=dict(process_exit=killed.returncode,pointer_preserved=True,affected_tickets=1,
                    delta_seconds=elapsed,full_seconds=fulltime,exact_match=True,delta=stats)
        (ROOT/'recovery.json').write_text(json.dumps(result,indent=2))
        print(result)
if __name__=='__main__':verify()
