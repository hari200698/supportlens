select 1 where (select count(*) from incident_input)<>(select sum(updates) from {{ ref('cases') }})
or exists(select ticket from {{ ref('cases') }} group by ticket having count(*)<>1)
or exists(select * from {{ ref('transitions') }} where dwell<0)
or exists(select request from search_stages group by request having count(*) filter(kind='search.received')<>1
or count(*) filter(kind in ('search.failed','search.returned'))<>1)
or (select count(distinct request) from search_stages)<>(select count(*) from {{ ref('requests') }})
