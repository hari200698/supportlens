"""Three isolated DuckDB delivery benchmarks. Excludes source parsing and dbt."""
import os,sys,time,subprocess,json,ctypes,platform
from pipeline import active,ROOT
def peak():
    if os.name!='nt':
        import resource
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/(1048576 if sys.platform=='darwin' else 1024)
    data=(ctypes.c_size_t*11)()
    data[0]=ctypes.sizeof(data)
    if not ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1),ctypes.byref(data),ctypes.sizeof(data)):raise OSError()
    return data[1]/1048576

def run():
    import duckdb
    d=duckdb.connect()
    d.execute("set threads=3; set memory_limit='1200MB'")
    d.execute("attach '"+(active()/'warehouse.duckdb').resolve().as_posix()+"' as wh (read_only)")
    d.execute("""create table seed as select row_number() over(order by src,payload) as i,src,
     case when src='incident' then concat_ws('|',payload->>'ticket',payload->>'revision',payload->>'updated')
     else payload->>'id' end as k,md5(payload) as fingerprint from wh.delivery""")
    size=d.execute('select count(*) from seed').fetchone()[0]
    n=10000000
    start=time.perf_counter()
    d.execute(f"""create temp table attempts as select a.j,s.src,s.k,s.fingerprint
        from range({n}) a(j) join seed s on s.i=(a.j%{size})+1""")
    d.execute("""create table reduced as select src,k,min(fingerprint) as fingerprint,
       count(*) as copies,max(fingerprint)<>min(fingerprint) as conflict from attempts group by 1,2""")
    total,unique,conflicts=d.execute('select sum(copies),count(*),sum(conflict::int) from reduced').fetchone()
    diff=d.execute("""select count(*) from (select src,k,fingerprint from seed except select src,k,fingerprint from reduced)""").fetchone()[0]
    if total!=n or unique!=size or conflicts or diff:raise ValueError('Mismatch')
    elapsed=time.perf_counter()-start
    print(json.dumps(dict(deliveries=total,identities=unique,retries=total-unique,elapsed_s=round(elapsed,3),
     rows_s=round(n/elapsed),peak_working_set_mib=round(peak(),1),duckdb=duckdb.__version__,threads=3,cpu=platform.processor())))
if __name__=='__main__':
    if '--single' in sys.argv:run()
    else:
        results=[]
        for _ in range(3):
            item=json.loads(subprocess.check_output([sys.executable,'bench.py','--single'],text=True))
            results.append(item)
            print(item,flush=True)
            (ROOT/'bench.json').write_text(json.dumps(results,indent=2))
