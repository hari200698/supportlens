"""Single-worker loopback application. Event UUIDs are deterministic within a request."""
from http.server import HTTPServer,BaseHTTPRequestHandler
from pathlib import Path
from ingest import ROOT
import json,time,uuid,sqlite3,re,threading,secrets,http.client,platform,sys
from collections import deque
import math
KINDS={'search.received':{'length':int},'search.retrieved':{'candidates':int},
       'search.ranked':{'score':float},'search.returned':{'matches':list,'count':int},
       'search.failed':{'stage':str,'error':str},'feedback.given':{'choice':str}}
def valid(e):
    fields={'id':str,'version':int,'app':str,'run':str,'request':str,'time':int,'traffic':str,'topic':str,'kind':str,'ms':float}
    kind=e['kind']
    schema={**fields,**KINDS[kind]}
    if set(e)!=set(schema) or any(type(e[k])!=t for k,t in schema.items()):return False
    if not 0<e['time']<2**63 or not math.isfinite(e['ms']) or e['ms']<0:return False
    if kind=='search.received' and not 1<=e['length']<=300:return False
    if kind=='search.ranked' and not 0<=e['score']<=1:return False
    if kind=='search.retrieved' and not 0<=e['candidates']<=40:return False
    if e['version']!=1 or e['app']!='2.0' or e['traffic'] not in ('manual','test','replay') or e['topic'] not in ('Azure','M365','Other','Unknown'):return False
    if not all(re.fullmatch('[a-f0-9]{32}',e[k]) for k in ('id','run','request')):return False
    if kind=='search.returned':
        return len(e['matches'])==e['count'] and all(isinstance(m,list) and len(m)==2 and all(isinstance(n,str) and n.isdigit() for n in m) for m in e['matches'])
    if kind=='search.failed':return e['stage'] in ('retrieve','rank','return') and e['error'] in ('database','internal')
    if kind=='feedback.given':return e['choice'] in ('helpful','unhelpful','escalate')
    return True

class App:
    def __init__(self,path,traffic='manual'):
        self.path=path
        self.traffic=traffic
        self.run=uuid.uuid4().hex
        self.failed=0
        self.requests={}
        self.pending=deque(maxlen=512)
        self.dropped=0
    def emit(self,rid,kind,start,**attrs):
        key=rid+kind+attrs.get('choice','')
        event=dict(id=uuid.uuid5(uuid.UUID(self.run),key).hex,version=1,app='2.0',run=self.run,
                   request=rid,time=time.time_ns(),traffic=self.traffic,topic=self.requests[rid],kind=kind,
                   ms=round((time.perf_counter()-start)*1000,3),**attrs)
        try:
            if not valid(event):raise ValueError()
            line=json.dumps(event,allow_nan=False)+'\n'
            if len(self.pending)==self.pending.maxlen:self.dropped+=1
            self.pending.append(line)
            with open(self.path,'a',encoding='utf8') as f:
                while self.pending:
                    f.write(self.pending[0])
                    f.flush()
                    self.pending.popleft()
        except (OSError,ValueError,TypeError,KeyError):
            self.failed+=1
            if self.failed==1:print('Telemetry unavailable',file=sys.stderr)
    def find(self,db,q,topic):
        start=time.perf_counter()
        rid=uuid.uuid4().hex
        self.requests[rid]=topic
        self.emit(rid,'search.received',start,length=len(q))
        stage='retrieve'
        try:
            t=time.perf_counter()
            terms=list(dict.fromkeys(re.findall('[a-z0-9]{3,28}',q.lower())))[:10]
            rows=db.execute("select rowid,title,bm25(kb,0,0,6,1,0,0) from kb where kb match ? order by 3 limit 40",(' OR '.join(terms),)).fetchall() if terms else []
            self.emit(rid,'search.retrieved',t,candidates=len(rows))
            stage='rank'
            t=time.perf_counter()
            def score(row):return len(set(terms)&set(re.findall('[a-z0-9]+',row[1].lower())))/len(terms)
            ranked=sorted([(score(r),-r[2],r[0]) for r in rows],reverse=True)
            self.emit(rid,'search.ranked',t,score=float(ranked[0][0]) if ranked else 0.)
            stage='return'
            results=[]
            for overlap,_,i in ranked[:3]:
                if overlap<.25:break
                a,b,title,answer,url=db.execute('select qid,aid,title,answer,url from kb where rowid=?',(i,)).fetchone()
                results.append(dict(qid=a,aid=b,title=title,answer=answer,url=url if url.startswith('https://learn.microsoft.com/') else ''))
            self.emit(rid,'search.returned',start,count=len(results),matches=[[r['qid'],r['aid']] for r in results])
            return dict(request=rid,results=results,ms=round((time.perf_counter()-start)*1000,2))
        except Exception as exc:
            self.emit(rid,'search.failed',start,stage=stage,error='database' if isinstance(exc,sqlite3.Error) else 'internal')
            raise

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def reply(self,b,mime='application/json'):
        self.send_response(200)
        self.send_header('Content-Type',mime+'; charset=utf-8')
        self.send_header('Content-Length',str(len(b)))
        self.end_headers()
        self.wfile.write(b)
    def do_GET(self):
        if self.path!='/':return self.send_error(404)
        self.reply(Path('portal.html').read_bytes(),'text/html')
    def do_POST(self):
        app=self.server.app
        try:
            n=int(self.headers.get('Content-Length','0'))
            if self.path!='/search' or not 0<n<=12000 or self.headers.get('Content-Type')!='application/json':raise ValueError()
            d=json.loads(self.rfile.read(n))
            if not isinstance(d,dict):raise ValueError()
            if d.get('kind') in ('helpful','unhelpful','escalate'):
                rid=d['request']
                if rid not in app.requests:raise ValueError()
                if (rid,d['kind']) not in self.server.feedback:
                    app.emit(rid,'feedback.given',time.perf_counter(),choice=d['kind'])
                    self.server.feedback.add((rid,d['kind']))
                return self.reply(b'{}')
            q=d['query']
            if not isinstance(q,str) or not q.strip() or len(q)>300:raise ValueError()
            topic=d['topic'] if app.traffic=='replay' else 'Unknown'
        except (ValueError,TypeError,KeyError):return self.send_error(400)
        try:out=app.find(self.server.db,q,topic)
        except Exception:return self.send_error(500)
        self.reply(json.dumps(out).encode())

def serve(server):
    server.db=sqlite3.connect(ROOT/'sources.db')
    server.feedback=set()
    try:server.serve_forever()
    finally:server.db.close()

def replay():
    from prepare import verify
    db=sqlite3.connect(ROOT/'sources.db')
    verify(db)
    queries=db.execute('select query,topic from hold order by qid').fetchall()
    db.close()
    tmp=ROOT/'replay.tmp'
    tmp.write_text('')
    with HTTPServer(('127.0.0.1',0),Handler) as server:
        server.app=App(tmp,'replay')
        worker=threading.Thread(target=serve,args=(server,),daemon=True)
        worker.start()
        start=time.perf_counter()
        errors=0
        try:
            for i,(q,topic) in enumerate(queries,1):
                conn=http.client.HTTPConnection('127.0.0.1',server.server_port,timeout=30)
                conn.request('POST','/search',json.dumps(dict(query=q[:300],topic=topic)),{'Content-Type':'application/json'})
                resp=conn.getresponse()
                errors+=resp.status!=200
                resp.read()
                conn.close()
                if i%500==0:print(i,flush=True)
        finally:
            server.shutdown()
            worker.join()
    if server.app.failed:raise RuntimeError('Incomplete logging')
    tmp.replace(ROOT/'replay.jsonl')
    (ROOT/'load.json').write_text(json.dumps(dict(seconds=time.perf_counter()-start,errors=errors,requests=i,concurrency=1,platform=platform.platform(),cpu=platform.processor()),indent=2))

if __name__=='__main__':
    if '--replay' in sys.argv:replay()
    else:
        with HTTPServer(('127.0.0.1',8766),Handler) as s:
            s.app=App(ROOT/'manual.jsonl')
            serve(s)
