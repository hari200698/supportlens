{{ config(materialized='incremental',unique_key='ticket',incremental_strategy='delete+insert') }}
select *,lag(team) over w as previous_team,lag(stage) over w as previous_stage,
 date_diff('minute',updated,lead(updated) over w) as dwell,
 row_number() over(partition by ticket order by updated desc,revision desc) as rev
from incident_input
{% if is_incremental() %} where ticket in (select entity from affected where src='incident') {% endif %}
window w as (partition by ticket order by updated,revision)
