"""BigQuery tables and transactional publication. One serialized workflow writer."""
from datetime import datetime
import io
import json
from pathlib import Path

FIELDS="""number INT64, title STRING, state STRING, created_at TIMESTAMP, updated_at TIMESTAMP,
content_hash STRING, reporter_type STRING, labels ARRAY<STRING>, model STRING, prompt_version STRING,
problem_type STRING, components ARRAY<STRING>, error_text STRING, truncated BOOL"""
MAX_RUNS=20
MAX_CALLS=3800
DDL=f"""
CREATE TABLE IF NOT EXISTS issue_evaluations (version STRING,run_id STRING,report STRING);
CREATE TABLE IF NOT EXISTS issues ({FIELDS}, run_id STRING) CLUSTER BY number;
CREATE TABLE IF NOT EXISTS issue_runs (
run_id STRING,started_at TIMESTAMP,finished_at TIMESTAMP,status STRING,fetched INT64,
tagged INT64,reused INT64,rejected INT64,reserved_calls INT64,calls INT64,
input_tokens INT64,output_tokens INT64,metered_calls INT64,estimated_usd FLOAT64)
PARTITION BY DATE(started_at);
ALTER TABLE issue_runs ADD COLUMN IF NOT EXISTS run_mode STRING;
CREATE TABLE IF NOT EXISTS issue_rejects (run_id STRING,number INT64,reason STRING,attempts INT64);
CREATE TABLE IF NOT EXISTS issue_cohort (number INT64,reporter_type STRING,labels ARRAY<STRING>,
problem_type STRING,components ARRAY<STRING>,prompt_version STRING,model STRING,outcome STRING);
"""


def allowance(initial,n,used,runs):
    limit=min(n*3,650 if initial else 200)
    if runs>=MAX_RUNS or used+limit>MAX_CALLS:
        raise RuntimeError("pilot limit reached; review billing")
    return limit


class Store:
    def __init__(self,project):
        from google.cloud import bigquery as bq
        self.bq=bq
        self.project=project
        self.db=bq.Client(project=project,location="us-central1")
        self.dataset=self.db.dataset("supportlens")
        self.query(DDL)

    def query(self,sql,**values):
        params=[]
        for key,v in values.items():
            if isinstance(v,list):
                params.append(self.bq.ArrayQueryParameter(key,"INT64",v))
            else:
                kind={str:"STRING",int:"INT64",datetime:"TIMESTAMP",bool:"BOOL"}[type(v)]
                params.append(self.bq.ScalarQueryParameter(key,kind,v))
        cfg=self.bq.QueryJobConfig(default_dataset=self.dataset,query_parameters=params,
                                   maximum_bytes_billed=500_000_000)
        return [dict(row.items()) for row in self.db.query(sql,job_config=cfg).result()]

    def checkpoint(self):
        last=self.query("SELECT MAX(started_at) AS mark FROM issue_runs WHERE status='success'")[0]["mark"]
        retry=self.query("""SELECT DISTINCT r.number FROM issue_rejects r
            JOIN issue_runs x USING(run_id) LEFT JOIN issues i USING(number)
            LEFT JOIN issue_runs y ON i.run_id=y.run_id
            WHERE i.number IS NULL OR y.started_at<x.started_at""")
        return last,[r["number"] for r in retry] if last else []

    def cache(self,ids):
        return {r["number"]:r for r in self.query("""SELECT number,model,prompt_version,
            content_hash,problem_type,components,error_text FROM issues WHERE number IN UNNEST(@ids)""",ids=ids)}

    def reserve(self,run,started,n,initial,mode):
        usage=self.query("SELECT COUNT(*) AS runs,IFNULL(SUM(reserved_calls),0) AS used FROM issue_runs")[0]
        limit=allowance(initial,n,**usage)
        self.query("""INSERT INTO issue_runs(run_id,started_at,status,fetched,reserved_calls,run_mode)
                    VALUES(@run,@started,'reserved',@n,@limit,@mode)""",run=run,started=started,n=n,limit=limit,mode=mode)
        return limit

    def smoke_passed(self):
        return self.query("SELECT COUNT(*) AS n FROM issue_runs WHERE status='smoke_passed'")[0]["n"]>0

    def probe_failure(self,run,reason,message):
        self.query("ALTER TABLE issue_runs ADD COLUMN IF NOT EXISTS probe_error STRING")
        self.query("""UPDATE issue_runs SET status='probe_failed',calls=1,
            finished_at=CURRENT_TIMESTAMP(),probe_error=@detail WHERE run_id=@run""",
            detail=reason+" "+message,run=run)

    def smoke(self,run,counts,client,ok):
        self.query("""UPDATE issue_runs SET status=@status,finished_at=CURRENT_TIMESTAMP(),
                   tagged=@tagged,reused=@reused,rejected=@rejected,calls=@calls,
                   input_tokens=@inputs,output_tokens=@outputs,metered_calls=@metered,
                   estimated_usd=(@inputs*0.30+@outputs*2.50)/1000000 WHERE run_id=@run""",
                   run=run,status="smoke_passed" if ok else "smoke_failed",calls=client.calls,
                   inputs=client.inputs,outputs=client.outputs,metered=client.metered,**counts)

    def replay(self):
        merge=Path("issues_merge.sql").read_text().split("IF @ok THEN")[1].split("IF @initial THEN")[0]
        merge=merge.replace("STAGE","replay_input").replace("@run","incoming.run_id")
        self.query("""CREATE TEMP TABLE replay_input AS SELECT *, 'reused' AS outcome FROM issues;
            ASSERT (SELECT COUNT(*)>0 AND COUNT(*)=COUNT(DISTINCT number) FROM replay_input);
            BEGIN TRANSACTION;
            """+merge+merge+"""
            ASSERT (SELECT COUNT(*) FROM issues)=(SELECT COUNT(*) FROM replay_input);
            ASSERT NOT EXISTS(SELECT 1 FROM issues a FULL JOIN replay_input b USING(number)
                WHERE a.number IS NULL OR b.number IS NULL OR a.content_hash!=b.content_hash
                OR a.problem_type!=b.problem_type OR a.run_id!=b.run_id);
            ROLLBACK TRANSACTION;""")
        print("Repeated merge verified and rolled back")

    def finish(self,run,rows,counts,client,ok,initial):
        stage="stage_"+run
        self.query(f"""CREATE TABLE {stage} ({FIELDS}, outcome STRING,reason STRING,attempts INT64)
            OPTIONS(expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL 6 HOUR))""")
        ref=self.dataset.table(stage)
        try:
            if rows:
                config=self.bq.LoadJobConfig(source_format="NEWLINE_DELIMITED_JSON",
                                            schema=self.db.get_table(ref).schema)
                with io.BytesIO() as file:
                    for row in rows:
                        file.write((json.dumps(row)+"\n").encode())
                    job=self.db.load_table_from_file(file,ref,rewind=True,job_config=config)
                    job.result()
                    if job.output_rows!=len(rows):
                        raise ValueError("load count mismatch")
            sql=Path("issues_merge.sql").read_text().replace("STAGE",stage)
            self.query(sql,run=run,initial=initial,ok=ok,calls=client.calls,inputs=client.inputs,
                       outputs=client.outputs,metered=client.metered,**counts)
        finally:
            self.db.delete_table(ref,not_found_ok=True)
