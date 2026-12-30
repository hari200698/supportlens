"""Bounded Dataflow supervision. No cloud imports or side effects on import."""
import json
import os
import subprocess
import time
from collections import Counter
from pathlib import Path

TERMINAL = {'JOB_STATE_DONE','JOB_STATE_FAILED','JOB_STATE_CANCELLED','JOB_STATE_DRAINED'}
RETRY = (subprocess.SubprocessError, OSError, ValueError)

def atomic(path, data):
    path = Path(path)
    tmp = path.with_name(path.name + '.' + str(os.getpid()) + '.tmp')
    with tmp.open('w') as f:
        json.dump(data, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)

def differences(rows, expected):
    actual = Counter(map(tuple, rows))
    target = Counter(map(tuple, expected))
    return {'rows':sum(actual.values()),'distinct':len(actual),
            'missing':sum((target-actual).values()),'extra':sum((actual-target).values())}

def watch(job, state, clock=time.time, pause=time.sleep):
    while True:
        current=json.loads(state.read_text())
        if current['name']!=job.name or current.get('terminal') in TERMINAL:
            return
        if clock()>=current['deadline']:
            if current.get('submitted'):
                job.stop()
            return
        pause(10)

class Job:
    def __init__(self, cli, name, region, folder='.', sleep=time.sleep):
        self.cli, self.name, self.region, self.sleep = cli, name, region, sleep
        self.file = Path(folder) / (name + '.job')

    def status(self):
        if not self.file.exists():
            records = json.loads(self.cli('dataflow','jobs','list','--region='+self.region,
                '--status=all','--filter=name='+self.name,'--format=json'))
            ids = [r.get('id') for r in records if r.get('name') == self.name]
            if not ids:
                return None, 'UNCONFIRMED'
            if len(ids)!=1 or not ids[0]:
                raise RuntimeError('Ambiguous Dataflow job identity')
            atomic(self.file,ids[0])
        jid = json.loads(self.file.read_text())
        if not isinstance(jid,str) or not jid:
            raise RuntimeError('Missing job ID')
        record = json.loads(self.cli('dataflow','jobs','describe',jid,'--region='+self.region,'--format=json'))
        if record.get('name')!=self.name or record.get('id')!=jid:
            raise RuntimeError('Refusing to act on a different Dataflow job')
        return jid, record.get('currentState') or 'UNCONFIRMED'

    def stop(self, drain=False, attempts=45):
        for i in range(attempts):
            try:
                jid, state = self.status()
                print('Shutdown', jid, state, flush=True)
                if state in TERMINAL:
                    return state
                if state=='JOB_STATE_UPDATED':
                    raise RuntimeError('Check replacement job before releasing resources')
                if jid and state not in ('JOB_STATE_CANCELLING','JOB_STATE_DRAINING'):
                    action = 'drain' if drain and state=='JOB_STATE_RUNNING' and i<12 else 'cancel'
                    self.cli('dataflow','jobs',action,jid,'--region='+self.region)
            except RETRY as exc:
                print('Retrying shutdown:',str(exc)[:160],flush=True)
            self.sleep(8)
        raise RuntimeError('Shutdown unconfirmed. Dependencies retained. Retry --cleanup.')
