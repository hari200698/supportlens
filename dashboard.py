from html import escape
import json
def render(db,stage):
    output={}
    def table(name,sql):
        c=db.execute(sql)
        cols=[i[0] for i in c.description]
        rows=c.fetchall()
        output[name]=[dict(zip(cols,r)) for r in rows]
        def tr(row,tag):
            return '<tr>'+''.join(f'<{tag}>'+escape(str(x if x is not None else '—'))+f'</{tag}>' for x in row)+'</tr>'
        return '<h2>'+name+'</h2><table>'+tr(cols,'th')+''.join(tr(r,'td') for r in rows)+'</table>'
    def page(file,title,body):
        (stage/(file+'.html')).write_text("""<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
        <title>SupportLens</title><style>body{font:16px/1.5 system-ui;color:#17334b;background:#f2f6f8;max-width:1000px;padding:20px;margin:4vh auto}a{color:#08665e;margin-right:22px}table{background:white;border-collapse:collapse;width:100%;display:block;overflow:auto}td,th{text-align:left;padding:10px 16px;border-bottom:1px solid #dce5ea}th{background:#17334b;color:white}h2{margin-top:30px;font-size:20px}h1{max-width:800px}</style>
        <nav>SUPPORTLENS &nbsp; / &nbsp; <a href="support.html">Support</a><a href="search.html">Search</a><a href="health.html">Pipeline health</a></nav><h1>"""+title+'</h1>'+body,encoding='utf8')
    page('support','Where should routing be reviewed?',
      '<p>Review the highest-volume return route with both teams. Sample tickets to distinguish required approvals from avoidable transfers. Pilot a clearer assignment rule and track returns per 100 tickets alongside SLA misses and reopens.</p>'+
      table('Immediate returns after repeated teams are collapsed',"""select origin,via,count(*) as "Returns",count(distinct ticket) as Tickets,
      round(median(minutes_away)/60,1) as "Median hours away",round(sum(minutes_away)/60) as "Observed hours away"
      from loops group by 1,2 order by 3 desc,1,2 limit 10""")+
      '<p>Elapsed time includes work, nights and weekends. It cannot be interpreted as recoverable savings. Unknown assignments break a sequence.</p>'+
      'Final SLA flag false by peak reassignment count. The source counter includes analyst changes. Case complexity may influence both measures.'+
      table('Incident outcomes',"""select least(transfers,3) as "Moves (3 = 3+)",count(*) as Tickets,
      round(avg(missed)*100,2) as "Miss %",round(avg(waiting_minutes)/60,1) as "Mean wait h" from cases group by 1 order by 1""")+
      table('Same initial priority and category',"""with t as (select initial_priority,initial_category,
        count(*) filter(transfers=0) n0,count(*) filter(transfers>=3) n3,
        round(100*avg(missed) filter(transfers=0),1) rate0,round(100*avg(missed) filter(transfers>=3),1) rate3
        from cases group by 1,2) select * from t where n0>=30 and n3>=30 order by n3 desc,initial_category,initial_priority limit 8""")+
      'n0 and n3 count zero and three-plus transfers. Rates are percentages. Only groups with 30+ cases in each cohort appear.'+
      table('Most frequent observed team changes',"""select previous_team,team,count(*) as changes,round(median(dwell),1) as "Median min to next update" from handoffs group by 1,2 order by 3 desc,1,2 limit 8"""))
    page('search','Which replay searches are slow or empty?',
      'Automated traffic from held-out Microsoft titles and question text, truncated to 300 characters. Empty means no result cleared the overlap threshold. Times measure server processing in milliseconds, excluding network delivery.'+
      table('Request outcomes',"""select traffic,topic,count(*) requests,sum(failed) failures,count(*) filter(results=0) as empty_count,
       round(median(latency),1) as p50,round(quantile_cont(latency,.95),1) as p95 from requests group by 1,2 order by 1,2""")+
      table('Stage costs',"""select traffic,kind,count(*) as events,round(avg(ms),2) as mean_ms from search_stages group by 1,2 order by 1,2""")+
      'Returned time is cumulative. Retrieval and ranking are individual durations. No relevance or adoption claims.')
    page('health','Can this release be trusted?',
      'Published counts new winning versions in this batch. Current counts all published identities. Prior replacements are informational.'+
      table('Delivery accounting',"""select left(run,8) batch_id,totals->>'lines' as inputs,totals->>'published' as published,
      totals->>'duplicates' as retries,totals->>'superseded' as superseded,totals->>'quarantine' as rejected,
      totals->>'unreadable' as unreadable,totals->>'current' as "Current" from pipeline_runs""")+
      table('Rejected deliveries',"""select reason,count(*) as deliveries from rejected group by 1 order by 1""")+
      table('Late arrivals versus prior snapshot',"""select count(*) as late_events,count(distinct entity) as entities from late_arrivals"""))
    (stage/'metrics.json').write_text(json.dumps(output,indent=2,default=str))
