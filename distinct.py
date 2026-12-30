"""Vectorized bounded load test. Each projected incident is assigned a separate replay ID."""
import duckdb, time, json, tempfile, statistics, subprocess, sys, os
from pathlib import Path
def trial():
    start=time.perf_counter()
    cpu=time.process_time()
    durations=[]
    with tempfile.TemporaryDirectory() as tmp:
        db=duckdb.connect(config={'threads':2,'memory_limit':'768MB'})
        db.execute("""create table base as select row_number() over(order by data.ticket,data.updated,data.revision) -1 as n,
        data.ticket ticket,data.updated::timestamp ts,data.stage stage,data.team team,data.sla sla
        from read_json_auto('real/inputs.jsonl',sample_size=-1) where source='incident'
        and data.stage!='-100' and data.updated>=data.opened""")
        size=db.execute('select count(*) from base').fetchone()[0]
        assert size==141702
        for i in range(100):
            t=time.perf_counter()
            file=Path(tmp,f'{i}.parquet').as_posix().replace("'","''")
            db.execute(f"""copy (select id,ticket,team,stage,sla,
            ts+(id//{size})*interval '1 day' as event_time from range({i*100000},{(i+1)*100000}) r(id)
            join base on n=id%{size}) to '{file}' (format parquet)""")
            count,unique,lo,hi=db.execute("select count(*),count(distinct id),min(id),max(id) from read_parquet(?)",[file]).fetchone()
            if (count,unique,lo,hi)!=(100000,100000,i*100000,i*100000+99999):raise ValueError(i)
            durations.append(time.perf_counter()-t)
        rows=db.execute("""select time_bucket(interval '1 hour',event_time),team,count(*),sum(sla),bit_xor(hash(id,ticket,stage,event_time))
         from read_parquet(?) group by 1,2 order by 1,2""",[Path(tmp,'*.parquet').as_posix()]).fetchall()
        import hashlib
        checksum=hashlib.sha256(str(rows).encode()).hexdigest()
        if sum(r[2] for r in rows)!=10000000:raise ValueError('balance')
        db.close()
    elapsed=time.perf_counter()-start
    peak=memory()
    print(json.dumps(dict(seconds=elapsed,cpu_seconds=time.process_time()-cpu,peak_rss_bytes=peak,rows_per_second=10000000/elapsed,
      batch100k_p50_s=statistics.median(durations),batch100k_p95_s=sorted(durations)[94],distinct_ids=10000000,groups=len(rows),checksum=checksum)))
def memory():
    if os.name=='nt':
        import ctypes as c
        fields=(c.c_uint32*2)()
        buf=(c.c_size_t*12)()
        if not c.windll.psapi.GetProcessMemoryInfo(c.c_void_p(-1),c.byref(buf),c.sizeof(buf)):raise OSError()
        peak=buf[8//c.sizeof(c.c_size_t)]
    else:
        import resource
        peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    return peak
if __name__=='__main__':
    if '--trial' in sys.argv:trial()
    else:
        results=[json.loads(subprocess.check_output([sys.executable,__file__,'--trial'])) for _ in range(3)]
        if len({r['checksum'] for r in results})!=1:raise ValueError('nonrepeatable')
        Path('evidence/distinct.json').write_text(json.dumps(results,indent=2))
