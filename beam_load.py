"""Per-element Beam load path with exact per-shard bitmap validation."""
import apache_beam as beam
import json,subprocess,sys,time,tempfile,statistics
from pathlib import Path
from pipeline import normalize
from distinct import memory
N=100000

def expand(shard,templates):
    start=time.perf_counter()
    for i in range(shard*N,(shard+1)*N):
        yield i,templates[i%len(templates)],start

def project(event):
    i,(ts,team,sla),start=event
    return i//N,(i%N,ts//3600,team,1-sla,start)

class Verify(beam.CombineFn):
    def create_accumulator(self):return [bytearray(N),0,0,0,None]
    def add_input(self,a,v):
        pos,hour,team,miss,start=v
        if a[0][pos]:raise ValueError('duplicate')
        a[0][pos]=1
        a[1]+=1
        a[2]+=miss
        a[3]+=(pos+1)*(hour+team)
        a[4]=start if a[4] is None else min(start,a[4])
        return a
    def merge_accumulators(self,accs):
        it=iter(accs)
        a=next(it)
        for b in it:
            for i,x in enumerate(b[0]):
                if x:
                    if a[0][i]:raise ValueError('overlap')
                    a[0][i]=1
            for k in [1,2,3]:a[k]+=b[k]
            a[4]=min(a[4],b[4])
        return a
    def extract_output(self,a):
        if a[1]!=N or 0 in a[0]:raise ValueError('incomplete')
        return a[1:4]+[time.perf_counter()-a[4]]

def trial():
    from datetime import datetime
    from itertools import islice
    start=time.perf_counter()
    cpu=time.process_time()
    templates=[]
    with open('real/inputs.jsonl',encoding='utf8') as f:
        for line in islice(f,10000):
            v=normalize(line)
            if isinstance(v,str):continue
            d=json.loads(v[-1])
            templates.append((int((datetime.fromisoformat(v[5])-datetime(1970,1,1)).total_seconds()),sum(d['team'].encode()),d['sla']))
    with tempfile.TemporaryDirectory() as td:
        with beam.Pipeline(argv=['--runner=DirectRunner','--direct_num_workers=1','--direct_running_mode=in_memory']) as p:
            (p|beam.Create(range(100))|beam.FlatMap(expand,templates=templates)|beam.Map(project)
             |beam.CombinePerKey(Verify())|beam.Map(json.dumps)|beam.io.WriteToText(Path(td,'out').as_posix()))
        results=[json.loads(line) for file in Path(td).glob('out*') for line in file.read_text().splitlines()]
    elapsed=time.perf_counter()-start
    if sorted(k for k,v in results)!=list(range(100)):raise ValueError('shards')
    l=sorted(v[3] for k,v in results)
    print(json.dumps(dict(seconds=elapsed,cpu_s=time.process_time()-cpu,peak_bytes=memory(),rows_s=10000000/elapsed,
        shard_completion_p50_s=statistics.median(l),shard_completion_p95_s=l[94],totals=[sum(v[i] for k,v in results) for i in range(3)])))
if __name__=='__main__':
    if '--trial' in sys.argv:trial()
    else:
        results=[]
        for _ in range(3):
            results.append(json.loads(subprocess.check_output([sys.executable,__file__,'--trial']).splitlines()[-1]))
            if results[0]['totals']!=results[-1]['totals']:raise ValueError('drift')
            Path('evidence/beam_load.json').write_text(json.dumps(results,indent=2))
