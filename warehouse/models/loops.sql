with changes as (
 select ticket,updated,revision,team from {{ ref('transitions') }}
 where team is distinct from previous_team
), steps as (
 select *,lag(team,2) over w as origin,lag(team) over w as via,
 date_diff('minute',lag(updated) over w,updated) as minutes_away
 from changes window w as (partition by ticket order by updated,revision)
)
select ticket,updated,revision,origin,via,minutes_away from steps
where team=origin and team like 'Group %' and via like 'Group %'
