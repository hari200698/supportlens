"""Re-evaluate the exact 300 holdout IDs. Never advance the ingestion checkpoint."""
from datetime import datetime,timezone
import json
import os
import uuid

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from evaluate import score,split
import issues
import tagging


def download(holdout):
    with requests.Session() as session:
        session.headers.update(Authorization="Bearer "+os.environ["GITHUB_TOKEN"])
        session.mount("https://",HTTPAdapter(max_retries=Retry(total=3,backoff_factor=1,
                      status_forcelist=[429,500,502,503,504])))
        items={}
        for ref in holdout:
            n=ref["number"]
            response=session.get(f"{issues.URL}/{n}",timeout=30)
            response.raise_for_status()
            item=response.json()
            if item["number"]!=n or not issues.eligible(item):
                raise RuntimeError(f"Holdout identity changed: {n}")
            items[n]=item
        return items


def compare(cohort,items,rows):
    dev,test=split(cohort)
    if set(items)!={r["number"] for r in test}:
        raise ValueError("holdout changed")
    counts=issues.reconcile(items,rows)
    if counts["tagged"]!=300:
        raise ValueError("incomplete fresh predictions")
    predictions={r["number"]:r for r in rows}
    evaluated=[]
    audit={"unchanged":0,"changed":0,"unknown":0}
    flips={"both_correct":0,"only_v1":0,"only_v2":0,"both_wrong":0}
    for ref in test:
        n=ref["number"]
        pred=predictions[n]
        if pred["prompt_version"]!=tagging.VERSION or pred["model"]!=tagging.MODEL:
            raise ValueError("mixed versions")
        old_hash=ref.get("original_hash")
        current=tagging.prepare(items[n],_audit_v1=True)[0]["content_hash"]
        audit["unknown" if not old_hash else "unchanged" if old_hash==current else "changed"]+=1
        # Use only original references, even if a maintainer changed labels.
        evaluated.append(dict(pred,reporter_type=ref["reporter_type"],labels=ref["labels"]))
        truth=ref["reporter_type"]
        if truth in tagging.TYPES:
            matched=(truth==ref["problem_type"],truth==pred["problem_type"])
            flips[{(True,True):"both_correct",(True,False):"only_v1",
                   (False,True):"only_v2",(False,False):"both_wrong"}[matched]]+=1
    result=score(dev+evaluated)
    result.update(content_audit=audit,paired_type_results=flips,
                  design="Same 300 IDs and original labels, refetched text. Previous mismatches reviewed.")
    return result


def rescore(store):
    if store.query("SELECT 1 FROM issue_evaluations WHERE version=@v",v=tagging.VERSION):
        print("Returning the stored evaluation without new calls")
        return
    cohort=store.query("""SELECT c.*,IF(i.run_id=(
        SELECT run_id FROM issue_runs WHERE status='success' ORDER BY started_at LIMIT 1
        ),i.content_hash,NULL) AS original_hash
        FROM issue_cohort c LEFT JOIN issues i USING(number)""")
    _,test=split(cohort)
    items=download(test)
    run=uuid.uuid4().hex
    limit=store.reserve(run,datetime.now(timezone.utc),len(items),True,"rescore")
    client=tagging.CLIENT=tagging.Predictor(store.project,limit)
    rows=issues.transform(items,{})
    counts=issues.reconcile(items,rows)
    ok=not client.fatal and counts["tagged"]==300
    result=compare(cohort,items,rows) if ok else {}
    store.query("""BEGIN TRANSACTION;
        UPDATE issue_runs SET status=IF(@ok,'evaluated','evaluation_failed'),finished_at=CURRENT_TIMESTAMP(),
          tagged=@tagged,reused=@reused,rejected=@rejected,calls=@calls,input_tokens=@inputs,
          output_tokens=@outputs,metered_calls=@metered,estimated_usd=(@inputs*0.30+@outputs*2.50)/1000000
          WHERE run_id=@run AND status='reserved';
        ASSERT @@row_count=1;
        IF @ok THEN
          INSERT INTO issue_evaluations(version,run_id,report) VALUES(@v,@run,@report);
        END IF;
        COMMIT TRANSACTION;""",ok=ok,run=run,v=tagging.VERSION,report=json.dumps(result),
        calls=client.calls,inputs=client.inputs,outputs=client.outputs,metered=client.metered,**counts)
    if not ok:
        raise RuntimeError(client.fatal or "Incomplete rescore; no replacement score published")
