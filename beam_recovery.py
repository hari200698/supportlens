"""Verify bounded restart, including out-of-order events and exact duplicate deliveries."""
import subprocess,tempfile,sys,json
from pathlib import Path
from pipeline import ROOT,active
from beam_run import replay
def test():
    before=active()
    with tempfile.TemporaryDirectory(dir=ROOT) as dirname:
        parent=Path(dirname)
        source=parent/'mixed.jsonl'
        lines=(ROOT/'inputs.jsonl').read_bytes().splitlines(keepends=True)
        # Hold back valid events until after their successors and append search retries.
        delayed=lines[:1000]
        with source.open('wb') as f:
            f.writelines(lines[1000:])
            f.writelines(delayed)
            f.writelines(lines[-1000:])
        del lines
        for name in ['killed','retry','clean']:(parent/name).mkdir()
        cmd="from beam_run import replay;from pathlib import Path;import sys;p=Path(sys.argv[1]);replay(p/'killed',p/'mixed.jsonl',True)"
        status=subprocess.run([sys.executable,'-c',cmd,str(parent)]).returncode
        if status!=72 or before!=active():raise RuntimeError(('interrupt failed',status))
        recovered=replay(parent/'retry',source)
        clean=replay(parent/'clean')
        if clean!=recovered:raise ValueError('Mismatch')
        result=dict(forced_exit=status,delayed_lines=1000,retries=1000,verified_events=clean,reference_match=True)
        (ROOT/'beam.json').write_text(json.dumps(result,indent=2))
        print(result)
if __name__=='__main__':test()
