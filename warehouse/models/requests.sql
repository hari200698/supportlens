select request,traffic,topic,min(cast(to_timestamp(ts/1e9) at time zone 'UTC' as date)) as day,
 max(ms) filter(kind='search.returned') as latency,
 max(result_count) as results,
 count(*) filter(kind='search.failed') as failed,
 count(*) filter(kind='feedback.given') as feedback
from search_stages group by request,traffic,topic
