"""Beam validation, canonicalization and exact duplicate counting before transactional merge."""
import apache_beam as beam
from pathlib import Path
import tempfile,json

def classify(line):
    from pipeline import normalize,digest,code
    row=normalize(line)
    return code([row,digest(line) if isinstance(row,str) else None])

def process(path):
    with tempfile.TemporaryDirectory() as folder:
        prefix=Path(folder,'part').as_posix()
        with beam.Pipeline() as p:
            (p | beam.io.ReadFromText(path.resolve().as_posix())
               | beam.Map(classify)
               | beam.combiners.Count.PerElement()
               | beam.Map(json.dumps)
               | beam.io.WriteToText(prefix))
        for file in sorted(Path(folder).glob('part-*')):
            with file.open(encoding='utf8') as f:
                for line in f:
                    key,n=json.loads(line)
                    row,h=json.loads(key)
                    yield row,h,n
