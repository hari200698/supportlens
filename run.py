"""Single command local workflow. Use a fresh working directory for independent replays."""
import sys,subprocess
from pathlib import Path
from pipeline import active,ROOT
def run(*args):subprocess.run([sys.executable,*args],check=True)
if __name__=='__main__':
    if not (ROOT/'sources.db').exists():run('prepare.py')
    if not (ROOT/'replay.jsonl').exists():run('service.py','--replay')
    run('pipeline.py')
    run('-m','unittest','-v')
    run('beam_run.py')
    print('Review:',(active()/'support.html').resolve())
    if '--verify' in sys.argv:
        run('recovery.py')
        run('beam_recovery.py')
        run('scale.py')
        run('bench.py')
        run('beam_load.py')
        run('distinct.py')
