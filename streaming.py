"""First delivery per immutable ID within a five-minute event-time window."""
import apache_beam as beam
from apache_beam.transforms import trigger
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec
from apache_beam.coders import BooleanCoder
from typing import Tuple

class First(beam.DoFn):
    seen=ReadModifyWriteStateSpec('seen',BooleanCoder())
    def process(self,item,seen=beam.DoFn.StateParam(seen)):
        if not seen.read():
            seen.write(True)
            yield item[1],1

def counts(events):
    return (events
        | beam.WindowInto(beam.window.FixedWindows(300),allowed_lateness=60,
            trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
            accumulation_mode=trigger.AccumulationMode.ACCUMULATING)
        | beam.Map(lambda x:x).with_output_types(Tuple[str,str])
        | beam.ParDo(First())
        | beam.CombinePerKey(sum))
