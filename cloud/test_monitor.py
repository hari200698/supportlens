import unittest,tempfile,subprocess,json
from pathlib import Path
from unittest.mock import Mock
from lifecycle import Job,watch,atomic,differences

class Monitor(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state=Path(tmp.name)/'state'
        self.cli=Mock()
        self.job=Job(self.cli,'demo','us-central1',tmp.name,lambda _:None)
        self.info={'id':'123','name':'demo'}
        self.listing=json.dumps([self.info])
    def desc(self,state):
        return json.dumps(dict(self.info,currentState='JOB_STATE_'+state))
    def test_missing_list_state(self):
        self.cli.side_effect=[self.listing,self.desc('RUNNING')]
        self.assertEqual(self.job.status(),('123','JOB_STATE_RUNNING'))
    def test_startup_cancel_refused(self):
        self.cli.side_effect=[self.listing,json.dumps(self.info),subprocess.CalledProcessError(1,'cancel'),
                              self.desc('RUNNING'),'',self.desc('CANCELLED')]
        self.assertEqual(self.job.stop(),'JOB_STATE_CANCELLED')
        self.assertEqual(sum(c.args[2]=='cancel' for c in self.cli.call_args_list),2)
    def test_no_false_success(self):
        self.cli.return_value='[]'
        with self.assertRaises(RuntimeError):self.job.stop(attempts=2)
    def test_graceful_drain(self):
        self.cli.side_effect=[self.listing,self.desc('RUNNING'),'',self.desc('DRAINING'),self.desc('DRAINED')]
        self.assertEqual(self.job.stop(True),'JOB_STATE_DRAINED')
        self.assertEqual(self.cli.call_args_list[2].args[2],'drain')
    def test_ambiguous(self):
        self.cli.return_value=json.dumps([self.info,self.info])
        with self.assertRaises(RuntimeError):self.job.stop()
    def test_wrong_job(self):
        self.cli.side_effect=[self.listing,json.dumps(dict(self.info,name='other'))]
        with self.assertRaises(RuntimeError):self.job.stop()
    def test_multiplicity(self):
        self.assertEqual(differences(['a','a','b'],['a','b','b'])['missing'],1)
    def test_watchdog(self):
        atomic(self.state,dict(name='demo',deadline=20,submitted=True))
        self.job.stop=Mock()
        watch(self.job,self.state,lambda:21)
        self.job.stop.assert_called_once()
    def test_stale_watchdog(self):
        atomic(self.state,dict(name='other',deadline=20,submitted=True))
        watch(self.job,self.state,lambda:21)
        self.cli.assert_not_called()
    def test_id_from_runner(self):
        atomic(self.job.file,'123')
        self.cli.return_value=self.desc('DRAINED')
        self.job.stop()
        self.assertEqual(self.cli.call_count,1)
        self.assertEqual(self.cli.call_args.args[2],'describe')
