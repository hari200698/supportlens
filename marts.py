import os,shutil,subprocess,sys,csv,json
import duckdb
def build(db,stage):
    path=(stage/'warehouse.duckdb').resolve()
    os.environ.update(LENS_DB=str(path),DBT_SEND_ANONYMOUS_USAGE_STATS='false')
    with duckdb.connect(str(path)) as d:
        for name,query in [('affected','select * from changed'),('delivery','select src,payload from current_events'),
                           ('pipeline_runs','select * from runs'),('rejected','select * from exceptions'),('late_arrivals','select * from late')]:
            cursor=db.execute(query)
            file=stage/(name+'.csv')
            with file.open('w',newline='',encoding='utf8') as f:
                writer=csv.writer(f)
                writer.writerow([x[0] for x in cursor.description])
                writer.writerows(cursor)
            d.execute(f"create or replace table {name} as select * from read_csv(?,header=true,all_varchar=true)",[str(file)])
            file.unlink()
        d.execute("""create or replace table incident_input as select unnest(json_transform(payload,
          '{"ticket":"VARCHAR","revision":"INTEGER","updated":"TIMESTAMP","opened":"TIMESTAMP","stage":"VARCHAR",
            "team":"VARCHAR","handoffs":"INTEGER","priority":"VARCHAR","category":"VARCHAR","sla":"INTEGER"}'))
          from delivery where src='incident'""")
        d.execute("""create or replace table search_stages as select payload->>'request' as request,
          payload->>'kind' as kind,payload->>'traffic' as traffic,payload->>'topic' as topic,
          (payload->>'time')::bigint as ts,(payload->>'ms')::double as ms,
          (payload->>'count')::int as result_count from delivery where src='search'""")
    cmd=shutil.which('dbt',path=str(__import__('pathlib').Path(sys.executable).parent)) or 'dbt'
    subprocess.run([cmd,'build','--profiles-dir','.'],cwd='warehouse',check=True)
    with duckdb.connect(str(path)) as d:
        import dashboard
        dashboard.render(d,stage)
