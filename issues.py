"""Bounded GitHub ingestion. Run with python issues.py after keyless setup."""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import uuid

import apache_beam as beam
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import tagging

URL="https://api.github.com/repos/apache/beam/issues"


def eligible(item):
    user=item.get("user") or {}
    return ("pull_request" not in item and user.get("type")!="Bot"
            and not user.get("login","").lower().endswith("[bot]"))


def fetch(since,retry,get=None,target=500):
    if get is None:
        session=requests.Session()
        session.headers.update(Authorization="Bearer "+os.environ["GITHUB_TOKEN"],
                               Accept="application/vnd.github+json")
        session.mount("https://",HTTPAdapter(max_retries=Retry(total=3,backoff_factor=1,
                      status_forcelist=[429,500,502,503,504])))
        def get(url,params):
            r=session.get(url,params=params,timeout=30)
            r.raise_for_status()
            return r.json()
    params=dict(state="all",sort="updated",direction="desc",per_page=100)
    if since:
        params["since"]=(since-timedelta(hours=1)).isoformat()
    items={}
    for page in range(1,101):
        batch=get(URL,dict(params,page=page))
        for item in batch:
            if eligible(item):
                n=item["number"]
                if type(n)!=int or n<1:
                    raise ValueError("invalid issue ID")
                items.setdefault(n,item)
                if not since and len(items)==target:
                    break
        if len(batch)<100 or (not since and len(items)==target):
            break
    else:
        raise RuntimeError("pagination ceiling; checkpoint unchanged")
    if not since and len(items)!=target:
        raise RuntimeError("incomplete initial cohort")
    for n in sorted(set(retry)-items.keys()):
        item=get(f"{URL}/{n}",{})
        if item["number"]!=n or not eligible(item):
            raise RuntimeError("retry identity changed")
        items[n]=item
    return items


def transform(items,old):
    if not items:
        return []
    with tempfile.TemporaryDirectory() as folder:
        prefix=Path(folder,"batch").as_posix()
        with beam.Pipeline(argv=["--runner=DirectRunner","--direct_num_workers=1",
                                 "--direct_running_mode=in_memory"]) as pipeline:
            (pipeline | beam.Create(list(items.values()))
             | beam.Map(tagging.classify,old=old)
             | beam.Map(json.dumps)
             | beam.io.WriteToText(prefix))
        return [json.loads(line) for file in Path(folder).glob("batch-*")
                for line in file.read_text().splitlines()]


def reconcile(items,rows):
    if sorted(items)!=sorted(r["number"] for r in rows):
        raise ValueError("identity mismatch")
    counts={s:sum(r["outcome"]==s for r in rows) for s in ("tagged","reused","rejected")}
    if sum(counts.values())!=len(items):
        raise ValueError("unaccounted outcome")
    return counts


def publishable(fetched,rejected,fatal):
    return not fatal and rejected*10<=fetched


def main():
    from issue_store import Store
    from evaluate import report
    mode=os.environ.get("ISSUE_MODE","smoke")
    if mode not in {"smoke","publish","daily","replay"}:
        raise ValueError("unknown mode")
    store=Store(os.environ["GCP_PROJECT"])
    if mode=="daily" and store.query("SELECT COUNT(*) AS n FROM issue_runs")[0]["n"]>=8:
        print("Pilot ended. No further model calls.")
        return
    if mode=="replay":
        store.replay()
        report(store)
        return
    started=datetime.now(timezone.utc)
    run=uuid.uuid4().hex
    since,retry=store.checkpoint()
    if mode=="daily" and not since:
        raise RuntimeError("publish the initial cohort manually first")
    if mode=="smoke":
        since,retry=None,[]
    elif not since and not store.smoke_passed():
        raise RuntimeError("first run the 20-issue smoke test")
    items=fetch(since,retry,target=20 if mode=="smoke" else 500)
    old=store.cache(list(items))
    limit=store.reserve(run,started,len(items),since is None)
    client=tagging.CLIENT=tagging.Predictor(store.project,limit)
    if mode=="smoke":
        message=client.probe()
        if client.fatal:
            print("Vertex preflight failed before classification:",client.fatal,flush=True)
            store.probe_failure(run,client.fatal,message)
            raise RuntimeError("Check supportlens.issue_runs.probe_error in BigQuery")
        print("Vertex preflight passed",flush=True)
    rows=transform(items,old)
    counts=reconcile(items,rows)
    ok=publishable(len(items),counts["rejected"],client.fatal)
    rejects=[{k:r[k] for k in ("number","attempts","reason")} for r in rows if r["outcome"]=="rejected"]
    print("Reject diagnostics",rejects[:15],flush=True)
    Path("evidence").mkdir(exist_ok=True)
    Path("evidence/issue_diagnostics.json").write_text(json.dumps(dict(run=run,mode=mode,
        calls=client.calls,fatal=client.fatal,rejects=rejects,**counts),indent=2))
    if mode=="smoke":
        store.smoke(run,counts,client,ok)
        Path("evidence/issue_operations.md").write_text(
            f"## Smoke test {run}\n\nPassed: {ok}. Calls: {client.calls}. "
            f"Tagged: {counts['tagged']}. Reused: {counts['reused']}. Rejected: {counts['rejected']}.\n"
            + "".join(f"\n- Issue {r['number']}: {r['reason']} ({r['attempts']} attempts)" for r in rejects))
        print(dict(mode=mode,ok=ok,calls=client.calls,**counts))
        if not ok:
            raise RuntimeError(client.fatal or "smoke rejection rate")
        return
    store.finish(run,rows,counts,client,ok,since is None)
    print(dict(run=run,fetched=len(items),calls=client.calls,status="success" if ok else "failed",**counts))
    if not ok:
        raise RuntimeError(client.fatal or "reject threshold exceeded")
    report(store)


if __name__=="__main__":
    main()
