"""Bounded DirectRunner verification against the published snapshot. Never mutates CURRENT."""
import json,sys,subprocess,os,sqlite3,tempfile
from pathlib import Path
from pipeline import normalize,ROOT,active,code

def key_event(line):
    item=normalize(line)
    if isinstance(item,str):return ('reject',item),None
    src,key,g,h,entity,ts,payload=item
    return (src,key),(g,h,entity,ts,payload)

def reduce_event(pair):
    key,values=pair
    if key[0]=='reject':
        yield code(['reject',key[1],sum(1 for _ in values)])
        return
    versions={}
    for g,h,e,t,p in values:
        versions.setdefault(g,set()).add((h,e,t,p))
    for g,rows in versions.items():
        if len(rows)>1:raise ValueError('Conflicting source generation in verification stream')
    g=max(versions)
    h,e,t,p=next(iter(versions[g]))
    yield code([key[0],key[1],g,h,e,t,p])

def replay(path,source=None,interrupt=False):
    import apache_beam as beam
    from apache_beam.options.pipeline_options import PipelineOptions
    class MapEvents(beam.DoFn):
        def setup(self): self.count=0
        def process(self,line):
            self.count+=1
            if interrupt and self.count==25000:
                os._exit(72)
            yield key_event(line)
    with beam.Pipeline(runner='DirectRunner',options=PipelineOptions(['--direct_num_workers=1'])) as p:
        (p | beam.io.ReadFromText((source or ROOT/'inputs.jsonl').resolve().as_posix())
           | beam.ParDo(MapEvents()) | beam.GroupByKey() | beam.FlatMap(reduce_event)
           | beam.io.WriteToText((path/'part').resolve().as_posix()))
    with sqlite3.connect(active()/'events.db') as db:
        expected={tuple(r[:2]):tuple(r[2:]) for r in db.execute('select * from current_events')}
        rejects=dict(db.execute('select reason,count(*) from exceptions where run=? group by reason',(active().name,)))
    total=0
    for part in path.glob('part*'):
        with part.open(encoding='utf8') as f:
            for line in f:
                r=json.loads(line)
                if r[0]=='reject':
                    if rejects.pop(r[1])!=r[2]:raise ValueError('quarantine mismatch')
                elif expected.pop(tuple(r[:2]))!=tuple(r[2:]):raise ValueError('snapshot mismatch')
                else:total+=1
    if expected or rejects:raise ValueError('missing events')
    print('Matched',total,'published events and all rejection counts',flush=True)
    return total
if __name__=='__main__':
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:replay(Path(tmp))
