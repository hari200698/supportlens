select ticket,updated,previous_team,team,stage,dwell from {{ ref('transitions') }}
where previous_team<>team and previous_team<>'?' and team<>'?'
