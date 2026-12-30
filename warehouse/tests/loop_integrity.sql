select ticket,updated,revision from {{ ref('loops') }}
group by all having count(*)<>1 or min(minutes_away)<0 or bool_or(origin=via)
