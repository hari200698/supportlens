import sys
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
def transform(message):
    import contracts,hashlib,json
    line=message.decode()
    row=contracts.normalize(line)
    if isinstance(row,str):
        key=hashlib.sha256(message).hexdigest()
        return dict(src=json.loads(line)['source'],event_key=key,outcome=row,fingerprint=key)
    return dict(src=row[0],event_key=row[1],outcome='ok',fingerprint=row[3])
if __name__=='__main__':
    project,region,name,worker,bucket,sub,table=sys.argv[1:]
    options=PipelineOptions(['--runner=DataflowRunner','--project='+project,'--region='+region,
      '--job_name='+name,'--service_account_email='+worker,'--streaming','--enable_streaming_engine',
      '--num_workers=2','--max_num_workers=2','--autoscaling_algorithm=NONE','--machine_type=n1-standard-2',
      '--temp_location=gs://'+bucket+'/temp','--staging_location=gs://'+bucket+'/stage',
      '--setup_file=./setup.py','--disk_size_gb=50','--sdk_location=container'])
    p=beam.Pipeline(options=options)
    (p|beam.io.ReadFromPubSub(subscription=sub)
      |beam.Map(transform)
      |beam.io.WriteToBigQuery(table,create_disposition='CREATE_NEVER',method='STREAMING_INSERTS'))
    result=p.run()
    from lifecycle import atomic
    atomic(name+'.job',result.job_id())
    print('Submitted',result.job_id(),flush=True)
