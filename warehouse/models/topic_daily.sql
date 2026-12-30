select day,traffic,topic,count(*) as searches,sum(failed) as failures,
 count(*) filter(results=0) as empty_results,median(latency) as p50,
 quantile_cont(latency,.95) as p95 from {{ ref('requests') }} group by all
