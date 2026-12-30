"""One isolated trial. Run from Cloud Shell. Uses ADC without storing keys."""
import subprocess as sp,sys,time,os,json,uuid,pathlib,signal
from google.cloud import bigquery as bq,pubsub_v1 as ps
from lifecycle import Job,atomic,differences,TERMINAL,RETRY,watch
P=os.environ['SUPPORTLENS_PROJECT']
R='us-central1'
state=pathlib.Path('pilot-state.json')
def save():
    atomic(state,s)
def done(k):
    s[k]=True
    save()
def g(*a):
    return sp.check_output(['gcloud','--quiet','--project='+P,*a],text=True,timeout=25 if a[0]=='dataflow' else 120).strip()
if g('projects','describe',P,'--format=value(projectNumber)')!=os.environ['SUPPORTLENS_NUMBER']:raise SystemExit('Project mismatch')
s=json.loads(state.read_text()) if state.exists() else {'name':'sl'+uuid.uuid4().hex[:10]}
name=s['name']
worker=name+'@'+P+'.iam.gserviceaccount.com'
member='serviceAccount:'+worker
bucket=P+'-'+name
dataset=P+'.'+name
table=dataset+'.events'
sub='projects/'+P+'/subscriptions/'+name
topic='projects/'+P+'/topics/'+name
client=bq.Client(project=P,location=R)
role=['--member='+member,'--role=roles/dataflow.worker','--condition=None']
def create():
    print('Preparing',name)
    g('iam','service-accounts','create',name);done('sa')
    time.sleep(35)
    g('projects','add-iam-policy-binding',P,*role);done('role')
    g('storage','buckets','create','gs://'+bucket,'--location='+R,'--uniform-bucket-level-access','--soft-delete-duration=0');done('bucket')
    g('storage','buckets','add-iam-policy-binding','gs://'+bucket,'--member='+member,'--role=roles/storage.objectAdmin')
    g('pubsub','topics','create',name);done('topic')
    g('pubsub','subscriptions','create',name,'--topic='+name,'--message-retention-duration=1h');done('sub')
    g('pubsub','subscriptions','add-iam-policy-binding',name,'--member='+member,'--role=roles/pubsub.subscriber')
    ds=bq.Dataset(dataset);ds.location=R;ds.default_table_expiration_ms=86400000
    ds=client.create_dataset(ds);done('dataset')
    ds.access_entries=list(ds.access_entries)+[bq.AccessEntry('WRITER','userByEmail',worker)]
    client.update_dataset(ds,['access_entries'])
    client.create_table(bq.Table(table,schema=[bq.SchemaField(k,'STRING') for k in ['src','event_key','outcome','fingerprint']]))
    print('Scoped permissions ready')
job=Job(g,name,R)
def snapshot():
    expected=json.loads(pathlib.Path('expected.json').read_text())
    rows=[list(row) for row in client.list_rows(table,timeout=60)]
    stats=differences(rows,expected+expected[:100])
    stats.update(job=name,terminal=s.get('terminal'),requested_workers=2,observations=s.get('observations',[]))
    print('Comparison',stats,flush=True)
    if not stats['missing'] and not stats['extra']:
        atomic('verified-'+name+'.json',rows)
        atomic(name+'.receipt.json',stats)
        return True
    return False
def stop():
    preserve=s.get('preserve',False)
    if s.get('submitted'):
        s['terminal']=job.stop(drain=s.get('verified',False))
        save()
        if s.get('dataset'):
            try:preserve=not snapshot()
            except Exception as exc:
                print('Snapshot unavailable:',str(exc)[:160])
                preserve=True
            s['preserve']=preserve
        s['submitted']=False
        save()
    elif preserve and s.get('dataset'):
        preserve=not snapshot()
        s['preserve']=preserve
        save()
    for key,action in [
        ('sub',lambda:g('pubsub','subscriptions','delete',name)),
        ('topic',lambda:g('pubsub','topics','delete',name)),
        ('dataset',lambda:client.delete_dataset(dataset,delete_contents=True,not_found_ok=True)),
        ('bucket',lambda:g('storage','rm','--recursive','gs://'+bucket)),
        ('role',lambda:g('projects','remove-iam-policy-binding',P,*role)),
        ('sa',lambda:g('iam','service-accounts','delete',worker))]:
        if key=='dataset' and preserve:
            print('Retaining unmatched dataset until inspection. Table TTL still applies.')
            continue
        if s.get(key):
            try:
                action()
                s[key]=False;save()
                print('Removed',key)
            except Exception as exc:print('CHECK',key,str(exc)[:200])
    print('Cleanup status',s)
    if any(s.get(k) for k in ('sub','topic','dataset','bucket','role','sa')):
        raise RuntimeError('Cleanup incomplete. Inspect resources and retry --cleanup.')
def work():
    expected=set(map(tuple,json.load(open('expected.json'))))
    lines=pathlib.Path('records.jsonl').read_bytes().splitlines()
    if not 100<=len(lines)==len(expected)<50000:raise ValueError('Invalid trial size')
    pub=ps.PublisherClient()
    for i in range(0,len(lines)+100,500):
        futures=[pub.publish(topic,x) for x in (lines+lines[:100])[i:i+500]]
        for f in futures:f.result(timeout=60)
    print('Published',len(lines)+100,'including 100 duplicates')
    pub.stop()
    s['deadline']=time.time()+1200
    save()
    with open(name+'.watch.log','a') as log:
        sp.Popen([sys.executable,'-u','control.py','--watch',name],start_new_session=True,
                 stdin=sp.DEVNULL,stdout=log,stderr=sp.STDOUT)
    done('submitted')
    sp.run([sys.executable,'runner.py',P,R,name,worker,bucket,sub,P+':'+name+'.events'],check=True,timeout=240)
    for i in range(36):
        time.sleep(15)
        try:jid,current=job.status()
        except RETRY as exc:
            print('Status unavailable',str(exc)[:160])
            continue
        print('Job',jid,current,flush=True)
        s.setdefault('observations',[]).append({'epoch':time.time(),'state':current,'id':jid})
        save()
        if current=='UNCONFIRMED':continue
        if (not i%2 or current in TERMINAL) and snapshot():
            done('verified')
            return
        if current in TERMINAL:raise RuntimeError('Job stopped early')
    raise RuntimeError('Deadline')
if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='--watch' and sys.argv[2]==name:
        watch(job,state)
    elif sys.argv[1:]==['--cleanup'] and state.exists():stop()
    elif sys.argv[1:]==['--launch']:
        if state.exists():raise SystemExit('Previous trial exists. Inspect before reuse.')
        save()
        def timeout(*a):raise TimeoutError('Trial deadline')
        signal.signal(signal.SIGALRM,timeout)
        signal.alarm(1200)
        try:create();work()
        finally:
            signal.alarm(0)
            stop()
    else:raise SystemExit('Explicit --launch or --cleanup required')
