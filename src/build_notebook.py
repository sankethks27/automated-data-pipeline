"""Build notebook with actual Python execution and rich outputs; export HTML."""
import os
from pathlib import Path
import nbformat as nbf
from nbconvert import HTMLExporter
from IPython.core.interactiveshell import InteractiveShell
from IPython.utils.capture import capture_output
from .settings import ROOT
def md(s):return nbf.v4.new_markdown_cell(s)
def code(s):return nbf.v4.new_code_cell(s)
def create():
    cells=[
md("""# Phase 21 · Project 23 — Automated Data Pipeline
**Real transportation records, an auditable monthly ETL, and a reliable dimensional warehouse.**

An analyst needs trustworthy trip patterns and recorded fare totals from recurring monthly files, without duplicate facts or silent data loss. This project ingests the complete January–March 2024 NYC Taxi & Limousine Commission Green Taxi Parquet data, validates inputs, quarantines records that fail the analytical contract, loads DuckDB using a transactional partition replacement, and publishes SQL marts. The actual seven-task Apache Airflow DAG was run four times, including a January replay. This notebook analyzes the actual shipped artifacts; it does not emulate an Airflow run.

Source: [NYC TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Original monthly data, lookup and official field dictionary are included."""),
code("""from pathlib import Path
import sys,json
import pandas as pd
from IPython.display import display,Image
ROOT=Path.cwd().resolve()
if not (ROOT/'src').exists():ROOT=ROOT.parent
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
from src.settings import Paths,DEFAULT_MONTHS
from src.etl import conn,sha,check_stage
P=Paths(ROOT);R=ROOT/'reports'
def table(name):display(pd.read_csv(R/name,keep_default_na=False).round(4))
def plot(name):display(Image(filename=str(R/'figures'/name),width=950))
def query(sql):
    with conn(P.warehouse,read_only=True) as c:return c.sql(sql).df()
sources=json.loads((ROOT/'data/source_manifest.json').read_text())
assert all(sha(ROOT/s['path'])==s['sha256'] for s in sources)
display(pd.DataFrame(sources)[['path','bytes','sha256']])
raw=[]
with conn() as c:
    for m in DEFAULT_MONTHS:
        raw.append({'month':m,'raw_rows':c.execute('SELECT count(*) FROM read_parquet(?)',[str(P.raw_file(m))]).fetchone()[0]})
    display(c.execute('DESCRIBE SELECT * FROM read_parquet(?)',[str(P.raw_file('2024-01'))]).df()[['column_name','column_type']])
    display(c.execute('SELECT VendorID,lpep_pickup_datetime,lpep_dropoff_datetime,PULocationID,DOLocationID,trip_distance,total_amount FROM read_parquet(?) LIMIT 5',[str(P.raw_file('2024-01'))]).df())
display(pd.DataFrame(raw))
print('Original record count:',sum(d['raw_rows'] for d in raw))"""),
md("""## ETL design: bronze, silver, gold
Airflow resolves a monthly partition and transfers metadata using XCom, not the datasets. DuckDB reads Parquet and performs SQL transformations. Accepted and quarantine files retain 1-based original source row positions. Exact duplicate source records are deterministically retained once. The quality gate verifies integrity, coverage and rules prior to warehouse load; monthly partition replacement is transactional. The final reconciliation checks all fact counts and monetary totals, and confirms publication checksums."""),
code("""plot('01_pipeline_architecture.png')
for name in ['transform.sql','warehouse.sql','marts.sql']:
    print(name,':',len((ROOT/'sql'/name).read_text().splitlines()),'SQL lines')
print('Quality configuration:')
print((P.config).read_text())"""),
md("""## Data-quality decisions and quarantine
Analytical acceptance requires valid in-month pickup/dropoff timestamps, positive elapsed duration up to 1,440 minutes, positive finite distance up to 200 miles, nonnegative core amounts, known zone codes, and no later exact duplicate. These are educational policy choices, not TLC's authoritative judgment of whether a ride occurred. Legitimate zero-distance rides and monetary corrections can be quarantined. The source is preserved in full. The gate tolerates up to 25% rejection and records the first matched reason. Core financial sums use Decimal; missing optional fields stay missing."""),
code("""audit=pd.read_csv(R/'pipeline_results.csv')
assert (audit.raw_rows==audit.accepted_rows+audit.rejected_rows).all()
table('pipeline_results.csv')
table('quarantine_reasons.csv')
quality=[]
for m in DEFAULT_MONTHS:
    manifest=json.loads(P.manifest(m).read_text())
    checks=check_stage(m,P,manifest)
    assert all(checks.values())
    quality.extend({'month':m,'check':k,'passed':v} for k,v in checks.items())
display(pd.DataFrame(quality).pivot(index='check',columns='month',values='passed'))
plot('02_partition_reconciliation.png')
plot('03_quarantine_reasons.png')"""),
md("""## SQL data warehouse
One fact per accepted source record. The source hash and row number generate a deterministic trip ID for the exact version of the monthly file. Zone, date, and payment are logical dimensions. The partition audit table records only current loaded state and a separate history table tracks every successful load. SQL views provide analytics with one definition of accepted-record counts."""),
code("""display(query("SELECT table_name,estimated_size FROM duckdb_tables() WHERE NOT internal ORDER BY table_name"))
display(query("SELECT source_month, count(*) AS accepted_rows, count(DISTINCT trip_id) AS unique_ids, sum(total_amount) AS total_usd FROM fact_trip GROUP BY 1 ORDER BY 1"))
display(query("SELECT source_month, previous_rows, inserted_rows, rejected_rows, run_id FROM pipeline_load_history ORDER BY loaded_at_utc"))
display(query("SELECT f.source_month,f.source_row,z.borough,z.zone,f.trip_distance,f.total_amount FROM fact_trip f JOIN dim_zone z ON f.pickup_location_id=z.location_id LIMIT 8"))
recon=json.loads((P.marts/'warehouse_reconciliation.json').read_text())
assert recon['reconciled'] and recon['fact_trip_rows']==recon['unique_trip_ids']
print('Warehouse rows:',recon['fact_trip_rows'],'recorded total USD:',recon['recorded_total_usd'])"""),
md("""## Analytics: operational patterns (accepted trips only)
These are historical service patterns, not all NYC travel or all taxi revenue. Reported total is not profit or driver income. Source wall-clock timestamps may be affected by daylight saving. Use the source dashboard as an operational snapshot and the CSV marts for additional analysis."""),
code("""display(query('SELECT * FROM mart_monthly ORDER BY source_month'))
display(query('SELECT * FROM mart_pickup_zone ORDER BY accepted_trips DESC LIMIT 10'))
display(query('SELECT * FROM mart_payment ORDER BY accepted_trips DESC'))
plot('04_daily_pickups.png')
plot('05_hourly_pickups.png')
plot('06_pickup_boroughs.png')
plot('07_payment_mix.png')
plot('08_recorded_total.png')"""),
md("""## Apache Airflow execution and idempotency
Actual Apache Airflow 2.11.0 DAG.test mode ran January, February, March, then January again. This tests task dependencies and execution but not a continuously running schedule, distributed executor, or retry delay behavior. Logical dates are not wall-clock elapsed timing. Some task start/duration fields are not populated by DAG.test; use measured ETL function and DAG call timing instead. Full task- and run-level CSV, JSONL stage logs and Airflow execution log are included."""),
code("""runs=pd.read_csv(R/'airflow_dag_runs.csv')
tasks=pd.read_csv(R/'airflow_task_runs.csv')
assert len(runs)==4 and len(tasks)==28 and (runs.state=='success').all() and (tasks.state=='success').all()
display(runs[['sequence','month','state','tasks','elapsed_seconds','warehouse_rows','warehouse_total_usd']])
display(tasks.pivot(index='task_id',columns='sequence',values='state'))
replay=json.loads((R/'idempotency_test.json').read_text())
assert replay['passed'] and replay['before_replay']==replay['after_replay']
print(json.dumps(replay,indent=2))
plot('09_stage_elapsed.png')"""),
md("""## Test evidence and failure recovery
20 actual automated tests include source hashes, monthly boundaries, full source row counts, all quality gates, facts/dimensions, mart counts and checksums, Airflow run state, replay and six isolated deliberate failures (missing source, source corruption, schema drift, quality threshold, corrupted stage, unvalidated state). No real source is changed during these injections. Operational recovery is documented in the runbook. No production SLA is claimed."""),
code("""print((R/'test_results.txt').read_text().split('Ran 20 tests')[-1].strip())
assert (R/'test_results.txt').read_text().rstrip().endswith('OK')
display(pd.read_csv(R/'data_quality_checks.csv').groupby('month').passed.agg(['sum','count']))
display(pd.DataFrame([json.loads((R/'summary.json').read_text())]))
plot('10_automated_data_pipeline_overview.png')
print('All notebook reconciliation checks passed.')"""),
md("""## Next production steps
Move raw and stage artifacts to versioned storage, use production-supported Airflow with a dedicated metadata database, establish a concurrency-safe warehouse, add catalog/schema contracts and alerts, and make mart publication transactional as a group. Docker/WSL setup instructions are in README; the optional Docker recipe was not executed. New source months may require schema updates. The current release is a complete reproducible portfolio project for three genuine months, not a live production service. No additional data downloads are needed to reproduce the bundled results.""")
]
    return nbf.v4.new_notebook(cells=cells,metadata={'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python'}})
def main():
    n=create();cwd=Path.cwd();os.chdir(ROOT);shell=InteractiveShell.instance()
    try:
        i=0
        for c in n.cells:
            if c.cell_type!='code':continue
            i+=1;print('Executing cell',i,flush=True)
            with capture_output(stdout=True,stderr=True,display=True) as out:r=shell.run_cell(c.source,store_history=True)
            if not r.success:raise RuntimeError(f'Cell {i} failed: {out.stdout} {out.stderr}') from (r.error_before_exec or r.error_in_exec)
            c.execution_count=i;c.outputs=[]
            if out.stdout:c.outputs.append(nbf.v4.new_output('stream',name='stdout',text=out.stdout))
            if out.stderr:c.outputs.append(nbf.v4.new_output('stream',name='stderr',text=out.stderr))
            for rich in out.outputs:c.outputs.append(nbf.v4.new_output('display_data',data=rich.data,metadata=rich.metadata or {}))
    finally:os.chdir(cwd)
    n.metadata['execution_method']='Actual in-process IPython shell execution with saved outputs'
    target=ROOT/'notebooks/Automated_Data_Pipeline.ipynb';nbf.validate(n);nbf.write(n,target)
    exporter=HTMLExporter(template_name='lab');body,_=exporter.from_notebook_node(n)
    (ROOT/'reports/Automated_Data_Pipeline.html').write_text(body,encoding='utf-8')
    print('Notebook and HTML exported successfully')
if __name__=='__main__':main()
