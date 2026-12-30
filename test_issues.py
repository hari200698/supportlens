import json
import unittest
from datetime import datetime,timezone
from unittest.mock import Mock,patch

import evaluate
import issues
from issue_store import allowance
import tagging


def issue(n=1):
    return dict(number=n,title="[Bug]: Runner fails",body="- [x] Component: Python SDK\nOops",
                state="open",created_at="2026-01-01T00:00:00Z",updated_at="2026-01-02T00:00:00Z",
                labels=[{"name":"sdk-py"}],user={"type":"User","login":"user"})


def reply(code=200,kind="bug"):
    out=dict(problem_type=kind,components=["python"],error_text="Oops")
    response=Mock(status_code=code)
    response.json.return_value={"candidates":[{"content":{"parts":[{"text":json.dumps(out)}]}}],
                                "usageMetadata":{"promptTokenCount":110,"totalTokenCount":130}}
    return response


class Issues(unittest.TestCase):
    def setUp(self):
        self.session=Mock()
        self.session.post.return_value=reply()
        self.client=tagging.Predictor("unused",10,self.session)
        self.addCleanup(setattr,tagging,"CLIENT",tagging.CLIENT)
        tagging.CLIENT=self.client

    def test_filtered_and_overlap(self):
        def get(url,params):
            if not params:
                return issue(4)
            self.assertTrue(params["since"].startswith("2026-01-01T23"))
            return [issue(),dict(issue(2),pull_request={}),dict(issue(3),user={"type":"Bot"}),issue()]
        self.assertEqual(set(issues.fetch(datetime(2026,1,2,tzinfo=timezone.utc),[4],get)),{1,4})

    def test_pagination(self):
        def get(url,p):
            return [issue(99*(p["page"]-1)+i+1) for i in range(100)]
        self.assertEqual(len(issues.fetch(None,[],get)),500)

    def test_removed_answers(self):
        row,text=tagging.prepare(issue())
        self.assertEqual(row["reporter_type"],"bug")
        self.assertEqual(json.loads(text),{"title":"Runner fails","body":"Oops"})
        self.assertNotIn("email@example.com",tagging.redact("email@example.com"))

    def test_invalid_component(self):
        with self.assertRaises(ValueError):
            tagging.validate(dict(problem_type="bug",components=["invalid"],error_text=""),"{}")

    def test_error_must_be_exact(self):
        result=tagging.validate(dict(problem_type="bug",components=[],error_text="wrong"),'{"body":"Oops"}')
        self.assertEqual(result["error_text"],"")

    @patch("tagging.time.sleep")
    def test_retry(self,sleep):
        self.session.post.side_effect=[reply(429),reply(kind="bad"),reply()]
        self.assertEqual(tagging.classify(issue(),{})["outcome"],"tagged")
        self.assertEqual((self.client.calls,self.client.metered),(3,2))

    def test_auth_circuit(self):
        self.session.post.return_value=reply(403)
        for i in range(5):
            self.assertEqual(tagging.classify(issue(i),{})["outcome"],"rejected")
        self.assertEqual(self.client.calls,1)
        self.assertEqual(self.client.fatal,"http_403")

    def test_probe_denied(self):
        r=reply(403)
        r.json.return_value={"error":{"status":"PERMISSION_DENIED","message":"Billing denied for private project"}}
        self.session.post.return_value=r
        self.assertIn("private project",self.client.probe())
        self.assertEqual(self.client.fatal,"http_403_billing_PERMISSION_DENIED")
        self.assertEqual(self.client.calls,1)
        with self.assertRaises(RuntimeError):
            self.client.probe()

    def test_parallel_denial(self):
        from concurrent.futures import ThreadPoolExecutor
        import time
        def denied(*args,**kwargs):
            time.sleep(.03)
            return reply(403)
        self.session.post.side_effect=denied
        with ThreadPoolExecutor(4) as workers:
            rows=list(workers.map(lambda n:tagging.classify(issue(n),{}),range(20)))
        self.assertEqual(self.client.calls,1)
        self.assertEqual(sum(r["attempts"] for r in rows),1)
        self.assertEqual(sum(r["reason"]=="circuit_open" for r in rows),19)

    def test_thirteenth_request_rejected(self):
        self.client.limit=60
        bad=reply(400)
        bad.json.return_value={"error":{"status":"INVALID_ARGUMENT","message":"private input"}}
        self.session.post.side_effect=[reply()]*12+[bad]+[reply()]*7
        rows=[tagging.classify(issue(n),{}) for n in range(20)]
        self.assertEqual(rows[12]["reason"],"http_400_INVALID_ARGUMENT")
        self.assertEqual(self.client.calls,20)
        self.assertEqual(sum(r["outcome"]=="tagged" for r in rows),19)
        self.assertIsNone(self.client.fatal)

    def test_persistent_bad_request_stops(self):
        self.session.post.return_value=reply(400)
        rows=[tagging.classify(issue(n),{}) for n in range(20)]
        self.assertEqual(self.client.calls,3)
        self.assertEqual(self.client.fatal,"http_400")
        self.assertEqual(rows[-1]["reason"],"circuit_open")

    def test_contract(self):
        self.assertEqual(tagging.classify(dict(issue(),title=None),{})["reason"],"contract")
        self.assertEqual(self.client.calls,0)

    def test_beam_replay(self):
        first=issues.transform({1:issue()},{})[0]
        updated=dict(issue(),state="closed",updated_at="2026-01-04T00:00:00Z")
        second=issues.transform({1:updated},{1:first})[0]
        self.assertEqual((second["state"],second["outcome"],self.client.calls),("closed","reused",1))
        self.assertEqual(tagging.classify(dict(updated,body="changed"),{1:first})["outcome"],"tagged")
        self.assertEqual(tagging.classify(updated,{1:dict(first,prompt_version="old")})["outcome"],"tagged")

    def test_counts_alone_insufficient(self):
        with self.assertRaises(ValueError):
            issues.reconcile({1:{},2:{}},[{"number":1,"outcome":"tagged"}]*2)

    def test_budget(self):
        self.assertEqual(allowance(True,500,0,0),650)
        for used,runs in [(3700,2),(100,20)]:
            with self.assertRaises(RuntimeError):
                allowance(False,100,used,runs)
        used=890+allowance(True,300,890,5)
        for i in range(10):
            used+=allowance(False,100,used,6+i)
        self.assertEqual(used,3540)

    def test_form_hints(self):
        for hint in ("most feature requests","normal work","bugs"):
            body=f"Priority: 2 ({hint})\r\n  FAILURE: flaky\nComponent: IO\nCrash on startup"
            row,text=tagging.prepare(dict(issue(),body=body))
            self.assertEqual(json.loads(text)["body"],"Crash on startup")
            self.assertTrue(row["prompt_version"].startswith("v2-"))
            self.assertNotIn(hint,self.client_payload(body))

    def client_payload(self,body):
        tagging.classify(dict(issue(),body=body),{})
        return self.session.post.call_args.kwargs["json"]["contents"][0]["parts"][0]["text"]

    def test_same_ids_original_labels_and_content_audit(self):
        import rescore
        cohort=[dict(number=n,reporter_type="bug",problem_type="task",labels=["python"],
                     outcome="tagged") for n in range(500)]
        _,test=evaluate.split(cohort)
        items={r["number"]:issue(r["number"]) for r in test}
        test[0]["original_hash"]=tagging.prepare(items[test[0]["number"]],_audit_v1=True)[0]["content_hash"]
        test[1]["original_hash"]="changed"
        rows=[dict(number=n,problem_type="bug",reporter_type="task",components=["python"],
                   labels=[],model=tagging.MODEL,prompt_version=tagging.VERSION,outcome="tagged") for n in items]
        result=rescore.compare(cohort,items,rows)
        self.assertEqual(result["content_audit"],dict(unknown=298,changed=1,unchanged=1))
        self.assertEqual(result["paired_type_results"]["only_v2"],300)
        self.assertEqual(result["component_scored"],300)
        with self.assertRaises(ValueError):
            rescore.compare(cohort,items,rows[:-1])

    def test_gate(self):
        self.assertTrue(issues.publishable(500,50,None))
        self.assertFalse(issues.publishable(500,51,None))
        self.assertFalse(issues.publishable(500,1,"configuration"))

    def test_headings_do_not_reveal_form(self):
        _,text=tagging.prepare(dict(issue(),body="### What happened?\nCrash\n### Issue Components\n- [X] Java"))
        self.assertEqual(json.loads(text)["body"],"Crash")

    def test_merge(self):
        from pathlib import Path
        try:
            import duckdb
        except ImportError:
            self.skipTest("DuckDB is installed in the verification workflow")
        from issue_store import FIELDS
        sql=Path("issues_merge.sql").read_text().split("IF @ok THEN")[1].split("IF @initial THEN")[0]
        ddl=FIELDS.replace("ARRAY<STRING>","VARCHAR[]").replace("INT64","BIGINT")
        with duckdb.connect() as db:
            db.execute(f"create table issues ({ddl},run_id varchar)")
            db.execute(f"create table STAGE ({ddl},outcome varchar)")
            db.execute("insert into STAGE(number,updated_at,title,outcome) values (1,'2026-01-02','correct','tagged'),(2,'2026-01-01','bad','rejected')")
            for _ in range(2):
                db.execute(sql.replace("@run","'first'"))
            db.execute("update STAGE set updated_at='2026-01-01',title='stale'")
            db.execute(sql.replace("@run","'second'"))
            self.assertEqual(db.execute("select number,title,run_id from issues").fetchall(),[(1,"correct","first")])

    def test_score(self):
        rows=[dict(number=n,reporter_type="bug",problem_type="bug",components=["python"],
                   labels=["sdk-py"],model="fake",prompt_version="test",outcome="tagged") for n in range(500)]
        dev,test=evaluate.split(rows)
        self.assertFalse({r["number"] for r in dev}&{r["number"] for r in test})
        test[0]["problem_type"]="task"
        test[1]["reporter_type"]=None
        test[2]["labels"]=[]
        result=evaluate.score(rows[::-1])
        self.assertEqual(result["type_scored"],299)
        self.assertEqual(result["component_scored"],299)
        self.assertEqual(result["confusion_actual_by_predicted"]["bug"]["task"],1)
        self.assertEqual(result["baseline_agreement"],1)
        self.assertEqual(result["components"]["python"]["recall"],1)
