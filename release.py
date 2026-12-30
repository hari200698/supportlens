from pathlib import Path
import json,zipfile
e=Path('evidence')
panels=[]
for name in ['support','search','health']:
    html=(e/(name+'.html')).read_text(encoding='utf8')
    panels.append('<section id="'+name+'">'+html.split('</nav>')[1]+'</section>')
head=html.split('<nav>')[0]
view=head+"""<style>body{max-width:1040px}nav{position:sticky;top:0;background:#f2f6f8;padding:16px 0}section{scroll-margin-top:78px;padding-bottom:32px;border-bottom:1px solid #bfced7}td,th{font-variant-numeric:tabular-nums}table{display:table}section{overflow:auto}@media print{section{break-before:page}nav{position:static}}</style>
<nav><b>SUPPORTLENS</b> &nbsp; / &nbsp; <a href="#support">Support</a><a href="#search">Search</a><a href="#health">Health</a><a href="#bench">Benchmarks</a></nav>"""
view+=''.join(panels)+'<section id="bench"><h1>How fast were the local replay tests?</h1><p>Each trial uses 10 million generated IDs derived from incident templates. Beam projects rows in memory and checks ID coverage. DuckDB writes and verifies Parquet and aggregates by hour and team. Neither measures deployed throughput.</p>'
for name,title in [('beam_load','Beam · in memory'),('distinct','DuckDB · Parquet')]:
    data=json.loads((e/(name+'.json')).read_text())
    assert len(data)==3
    view+='<h2>'+title+'</h2><table><tr><th>Trial</th><th>Seconds</th><th>Rows/s</th><th>Peak MiB</th><th>CPU seconds</th></tr>'
    for i,r in enumerate(data,1):
        view+=f"<tr><td>{i}</td><td>{r['seconds']:.2f}</td><td>{10000000/r['seconds']:,.0f}</td><td>{r.get('peak_bytes',r.get('peak_rss_bytes'))/1048576:.1f}</td><td>{r.get('cpu_s',r.get('cpu_seconds')):.2f}</td></tr>"
    view+='</table>'
(e/'SupportLens-Dashboard.html').write_text(view+'</section>',encoding='utf8')
out=Path('../outputs/SupportLens-V3-Verified.zip')
out.parent.mkdir(exist_ok=True)
with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as z:
    for glob in ['*.py','*.md','requirements.txt','.gitignore','portal.html','warehouse/*.yml','warehouse/models/*.sql','warehouse/tests/*.sql','cloud/*.py','cloud/*.sh','cloud/*.md','infra/*.tf.json','.github/workflows/*.yml','evidence/*.html','evidence/*.txt','evidence/*.json']:
        for p in Path('.').glob(glob):
            if p.name!='.user.yml':z.write(p,'SupportLens/'+p.as_posix())
with zipfile.ZipFile(out) as z:
    assert not z.testzip()
    assert not any('records.jsonl' in p or 'expected.json' in p for p in z.namelist())
    print(len(z.namelist()),out.stat().st_size)
