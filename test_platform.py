import json,tempfile,unittest,sqlite3
from pathlib import Path
from pipeline import apply,normalize,ROOT,active,code
from prepare import verify
from service import App,valid
from beam_run import key_event,reduce_event
def line(g=1,count=0):
    return code(dict(source='incident',generation=g,data=dict(ticket='INC1',stage='New',
        opened='2016-01-01 00:00:00',updated='2016-01-01 00:01:00',revision=1,
        handoffs=count,reopens=0,sla=1,category='c',channel='voice',priority='p',caller='x',team='a')))
class Contracts(unittest.TestCase):
    def batch(self,lines):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        return db,apply(db,lines,'test')
    def test_correction_and_retries(self):
        for items in [[line(),line(2,3),line()],[line(2,3),line(),line()]]:
            db,s=self.batch(items)
            self.assertEqual((s['duplicates'],s['superseded'],s['current']),(1,1,1))
            self.assertEqual(db.execute('select g from current_events').fetchone()[0],2)
            self.assertEqual(db.execute('select count(*) from versions').fetchone()[0],2)
    def test_same_generation(self):
        _,s=self.batch([line(),line(1,3),line(2,4),'oops'])
        self.assertEqual((s['quarantine'],s['unreadable']),(2,1))
    def test_beam_functions(self):
        k,v=key_event(line())
        w=key_event(line(2,3))[1]
        self.assertEqual(json.loads(next(reduce_event((k,[w,v,v]))))[2],2)
    def test_unknown_source(self):
        self.assertEqual(normalize('{}'),'envelope')
    def test_log_outage(self):
        with tempfile.TemporaryDirectory() as tmp:
            a=App(Path(tmp),'test')
            db=sqlite3.connect(ROOT/'sources.db')
            self.assertTrue(a.find(db,'windows update error','Other')['results'])
            self.assertEqual(a.failed,4)
            queued=list(a.pending)
            a.path=Path(tmp)/'restored'
            a.find(db,'outlook shared mailbox','Other')
            self.assertEqual(a.path.read_text().splitlines(keepends=True)[:4],queued)
            self.assertFalse(a.pending)
            db.close()
    def test_failure_redaction(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'events'
            a=App(p,'test')
            db=sqlite3.connect(':memory:')
            with self.assertRaises(sqlite3.Error):a.find(db,'privatecanary','Other')
            db.close()
            data=p.read_text()
            self.assertNotIn('privatecanary',data)
            self.assertEqual(json.loads(data.splitlines()[-1])['kind'],'search.failed')
    def test_index(self):
        db=sqlite3.connect(ROOT/'sources.db')
        verify(db)
        db.close()
    def test_traces(self):
        requests={}
        ids=set()
        with (ROOT/'replay.jsonl').open() as f:
            for raw in f:
                e=json.loads(raw)
                self.assertTrue(valid(e))
                self.assertFalse(valid(dict(e,query='private')))
                self.assertNotIn(e['id'],ids)
                ids.add(e['id'])
                requests.setdefault(e['request'],[]).append(e['kind'])
        self.assertEqual(len(requests),3000)
        for kinds in requests.values():
            self.assertEqual(kinds,['search.received','search.retrieved','search.ranked','search.returned'])
    def test_holdout_feedback(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'events'
            a=App(p,'test')
            import time
            rid='a'*32
            a.requests[rid]='Unknown'
            for _ in range(2):a.emit(rid,'feedback.given',time.perf_counter(),choice='helpful')
            self.assertEqual(len({json.loads(x)['id'] for x in p.read_text().splitlines()}),1)
