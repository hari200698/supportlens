"""10M retry-heavy replay. Collapse identical bytes before the shared validated load."""
from pipeline import active,publish,ROOT
from bench import peak
from collections import Counter
from pathlib import Path
import sys,subprocess,time,tempfile,json,itertools,duckdb
N=10_000_000
def once():
    with tempfile.TemporaryDirectory(dir=ROOT) as temp:
        root=Path(temp)
        t=time.perf_counter()
        # Cycle the bounded source in memory. Rejects are preserved individually.
        from pipeline import normalize
        with (ROOT/'inputs.jsonl').open('rb') as f:
            counts=Counter(itertools.islice(itertools.cycle(f),N))
        if sum(counts.values())!=N:raise RuntimeError('truncated')
        compact=root/'events'
        rejected=0
        retries=0
        with compact.open('wb') as dst:
            for line,n in counts.items():
                if isinstance(normalize(line),str):
                    rejected+=n
                    for _ in range(n):dst.write(line)
                else:
                    dst.write(line)
                    retries+=n-1
        del counts
        result=publish(compact,root,models=True)
        elapsed=time.perf_counter()-t
        receipt=json.loads((result/'receipt.json').read_text())
        if receipt['published']+retries+rejected!=N or receipt['quarantine']!=rejected:raise ValueError(receipt)
        with duckdb.connect(str(result/'warehouse.duckdb')) as d:
            d.execute("attach '"+(active()/'warehouse.duckdb').resolve().as_posix()+"' as baseline (read_only)")
            for table in ['cases','transitions','handoffs','requests','topic_daily']:
                for left,right in [(table,'baseline.'+table),('baseline.'+table,table)]:
                    if d.execute(f'select * from {left} except all select * from {right} limit 1').fetchone():raise ValueError(table)
        row=dict(deliveries=N,published=receipt['published'],quarantined=rejected,exact_retries=retries,
            seconds=round(elapsed,3),deliveries_per_second=round(N/elapsed),parent_peak_mib=round(peak(),1),mart_parity=True)
        (ROOT/'last_scale.json').write_text(json.dumps(row))
if __name__=='__main__':
    if '--single' in sys.argv:once()
    else:
        rows=[]
        for i in range(3):
            subprocess.run([sys.executable,'scale.py','--single'],check=True)
            rows.append(json.loads((ROOT/'last_scale.json').read_text()))
            (ROOT/'scale.json').write_text(json.dumps(rows,indent=2))
            print(rows[-1],flush=True)
