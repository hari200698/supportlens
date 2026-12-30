{{ config(materialized='incremental',unique_key='ticket',incremental_strategy='delete+insert') }}
select ticket, count(*) as updates,max(handoffs) as transfers,
 first(priority order by updated,revision) as initial_priority,
 first(category order by updated,revision) as initial_category,
 max(1-sla) filter(rev=1) as missed,
 sum(case when stage like 'Awaiting%' then coalesce(dwell,0) else 0 end) as waiting_minutes
from {{ ref('transitions') }}
{% if is_incremental() %} where ticket in (select entity from affected where src='incident') {% endif %}
group by ticket
