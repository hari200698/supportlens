import unittest
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that,equal_to
from streaming import counts

class Pane(beam.DoFn):
    def process(self,pair,w=beam.DoFn.WindowParam,p=beam.DoFn.PaneInfoParam):
        yield int(w.start),pair[1],int(p.timing)

class Streaming(unittest.TestCase):
    def test_retries_watermark_and_expiry(self):
        def event(key,t):return beam.window.TimestampedValue((key,'support'),t)
        stream=(TestStream().advance_watermark_to(0)
            .add_elements([event('a',1),event('a',1),event('b',299)])
            .advance_watermark_to(301).add_elements([event('c',280),event('a',1)])
            .advance_watermark_to(361).add_elements([event('expired',5),event('d',300)])
            .advance_watermark_to_infinity())
        with beam.Pipeline(options=PipelineOptions(['--runner=DirectRunner','--streaming'])) as p:
            assert_that(counts(p|stream)|beam.ParDo(Pane()),equal_to([(0,2,1),(0,3,2),(300,1,1)]))
