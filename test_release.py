import json,tempfile,unittest,duckdb
from pathlib import Path
from unittest.mock import patch
from pipeline import publish,active
from test_platform import line

class Release(unittest.TestCase):
    def test_release_and_failed_build(self):
        with tempfile.TemporaryDirectory(dir='.') as tmp:
            root=Path(tmp)
            path=root/'sample.jsonl'
            rows=[]
            for i,team in enumerate(['Group A','Group A','Group B','Group A','?','Group A']):
                r=json.loads(line())
                r['data'].update(team=team,revision=i,updated=f'2016-01-01 00:0{i}:00')
                rows.append(json.dumps(r))
            path.write_text('\n'.join(rows+[rows[0],'invalid']))
            out=publish(path,root,models=True)
            stats=json.loads((out/'receipt.json').read_text())
            self.assertEqual((stats['duplicates'],stats['unreadable'],stats['current']),(1,1,6))
            with duckdb.connect(str(out/'warehouse.duckdb')) as d:
                self.assertEqual(d.execute('select origin,via,minutes_away from loops').fetchall(),[('Group A','Group B',1)])
            with patch('marts.build',side_effect=RuntimeError('dbt fault')):
                with self.assertRaisesRegex(RuntimeError,'dbt fault'):publish(path,root,models=True)
            self.assertEqual(active(root),out)
