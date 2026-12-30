"""Immutable cohort, aggregate-only reporting. Never publish issue bodies or error text."""
from collections import Counter
from pathlib import Path
import json
import random
import re

from tagging import TYPES,COMPONENTS,VERSION


def components(labels):
    found=set()
    for raw in labels:
        label=re.sub("[^a-z0-9]+"," ",raw.lower()).strip().removeprefix("component ")
        for code,names in {"python":["py","python"],"go":["go","golang"],"java":["java"]}.items():
            if any(label in (name,"sdk "+name,name+" sdk") for name in names):
                found.add(code)
        if label in ("io","i o","ios","io connectors","i o connectors"):
            found.add("io")
    return found


def split(rows):
    rows=sorted(rows,key=lambda r:r["number"])
    if len(rows)!=500 or len({r["number"] for r in rows})!=500:
        raise ValueError("expected 500 unique issues")
    random.Random(271828).shuffle(rows)
    return rows[:200],rows[200:]


def ratio(a,b):
    return round(a/b,5) if b else None


def wilson(k,n):
    if not n:
        return None
    p=k/n
    z=1.96
    center=p+z*z/(2*n)
    radius=z*((p*(1-p)+z*z/(4*n))/n)**0.5
    return [round((center+s*radius)/(1+z*z/n),5) for s in (-1,1)]


def score(rows):
    dev,test=split(rows)
    counts=Counter(r["reporter_type"] for r in dev if r["reporter_type"] in TYPES)
    baseline=max(TYPES,key=lambda t:counts[t]) if counts else None
    valid=[r for r in test if r["outcome"]!="rejected"]
    pairs=[(r["reporter_type"],r["problem_type"]) for r in valid if r["reporter_type"] in TYPES]
    n=len(pairs)
    hits=sum(a==b for a,b in pairs)
    matrix={a:{b:pairs.count((a,b)) for b in TYPES} for a in TYPES}
    f1={}
    for t in TYPES:
        f1[t]=ratio(2*matrix[t][t],sum(matrix[t].values())+sum(m[t] for m in matrix.values()))
    supported=[s for s in f1.values() if s is not None]
    labeled=[(components(r["labels"]),set(r["components"])) for r in valid if components(r["labels"])]
    metrics={}
    for c in COMPONENTS:
        tp=sum(c in a and c in b for a,b in labeled)
        true=sum(c in a for a,b in labeled)
        predicted=sum(c in b for a,b in labeled)
        metrics[c]=dict(support=true,predicted=predicted,precision=ratio(tp,predicted),recall=ratio(tp,true))
    review=[dict(number=r["number"],reported=r["reporter_type"],predicted=r["problem_type"])
            for r in valid if r["reporter_type"] in TYPES and r["reporter_type"]!=r["problem_type"]][:10]
    return dict(seed=271828,development=200,holdout=300,rejected=300-len(valid),
                model=sorted({r["model"] for r in valid}),prompt=sorted({r["prompt_version"] for r in valid}),
                type_scored=n,type_excluded=300-n,agreement=ratio(hits,n),wilson95=wilson(hits,n),
                baseline=baseline,baseline_agreement=ratio(sum(a==baseline for a,b in pairs),n) if baseline else None,
                confusion_actual_by_predicted=matrix,per_type_f1=f1,macro_f1=ratio(sum(supported),len(supported)),
                component_scored=len(labeled),component_excluded=300-len(labeled),components=metrics,
                mismatch_review_queue=review)


def report(store):
    saved=store.query("SELECT report FROM issue_evaluations WHERE version=@v",v=VERSION)
    result=json.loads(saved[0]["report"]) if saved else {"status":"pending","version":VERSION}
    runs=store.query("""SELECT started_at,run_mode,status,fetched,tagged,reused,rejected,calls,
        input_tokens,output_tokens,metered_calls,estimated_usd,reserved_calls,
        TIMESTAMP_DIFF(finished_at,started_at,SECOND) AS seconds FROM issue_runs
        ORDER BY started_at DESC LIMIT 30""")
    distribution=store.query("""SELECT problem_type,COUNT(*) AS total FROM issues GROUP BY 1 ORDER BY 1""")
    folder=Path("evidence")
    folder.mkdir(exist_ok=True)
    (folder/"tagging.json").write_text(json.dumps(result,indent=2))
    summary=["# SupportLens issue operations","",
        "Counts reflect the latest stored version per issue. Times are UTC.","",
        " | ".join(f"{r['problem_type']} {r['total']}" for r in distribution),"",
        "| Started | Status | Fetched | Tagged | Reused | Rejected | Reject % | Calls | Metered | Estimated USD | Seconds |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in runs:
        percent=round(100*(r["rejected"] or 0)/r["fetched"],1) if r["fetched"] and r["status"]!="reserved" else "—"
        summary.append("| "+" | ".join(str(v) for v in [r["started_at"],r["status"],r["fetched"],
            r["tagged"],r["reused"],r["rejected"],percent,r["calls"],r["metered_calls"],
            r["estimated_usd"],r["seconds"]])+" |")
    days=len({r["started_at"].date() for r in runs if r["run_mode"]=="daily" and r["status"]=="success"})
    summary.extend(["",f"Successful scheduled days recorded in UTC: {days}","",
                    "## Same-ID reevaluation"])
    if saved:
        summary.append(f"Type agreement {result['agreement']} across {result['type_scored']} scored issues. "
                       f"Majority baseline {result['baseline_agreement']}. See tagging.json for content changes and exclusions.")
    else:
        summary.append("Awaiting v2 evaluation. The original score was withdrawn due to form hints.")
    (folder/"issue_operations.md").write_text("\n".join(summary),encoding="utf8")
    (folder/"issue_runs.json").write_text(json.dumps(runs,default=str,indent=2))


if __name__=="__main__":
    import os
    from issue_store import Store
    report(Store(os.environ["GCP_PROJECT"]))
