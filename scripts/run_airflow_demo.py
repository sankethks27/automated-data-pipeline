"""Genuine Airflow DAG.test runs against the bundled partitions, including one replay."""
import csv,hashlib,json,os,sys,time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
import pendulum,airflow
from dags.green_taxi_etl import dag_instance
from src.etl import conn
from src.settings import standard_paths
paths=standard_paths()
def snapshot():
    if not paths.warehouse.exists():return {'rows':0,'total_usd':'0.00','trip_id_sha256':None}
    with conn(paths.warehouse,read_only=True) as c:
        n,total=c.execute('SELECT count(*),coalesce(sum(total_amount),0) FROM fact_trip').fetchone()
        h=hashlib.sha256()
        for (key,) in c.execute('SELECT trip_id FROM fact_trip ORDER BY trip_id').fetchall():h.update(key.encode()+b'\n')
    return {'rows':n,'total_usd':str(total),'trip_id_sha256':h.hexdigest()}
def main():
    task_rows=[];run_rows=[];before_replay=None
    for i,month in enumerate(['2024-01','2024-02','2024-03','2024-01']):
        if i==3:before_replay=snapshot()
        began=time.monotonic();logical=pendulum.datetime(2024,4+i,1,tz='UTC')
        print('AIRFLOW DEMO:',airflow.__version__,month,logical,flush=True)
        run=dag_instance.test(execution_date=logical,run_conf={'month':month,'allow_download':False})
        state=str(run.state);after=snapshot()
        tis=run.get_task_instances()
        for ti in tis:
            task_rows.append({'sequence':i+1,'month':month,'dag_run_id':run.run_id,'task_id':ti.task_id,'state':str(ti.state),'try_number':ti.try_number,'start_date':str(ti.start_date),'end_date':str(ti.end_date),'duration_seconds':ti.duration})
        run_rows.append({'sequence':i+1,'month':month,'logical_date':str(logical),'dag_run_id':run.run_id,'state':state,'tasks':len(tis),'elapsed_seconds':round(time.monotonic()-began,3),'warehouse_rows':after['rows'],'warehouse_total_usd':after['total_usd']})
        assert state=='success' and len(tis)==7 and all(str(ti.state)=='success' for ti in tis),state
    after_replay=snapshot();assert before_replay==after_replay,'Replay altered fact data'
    out=paths.root/'reports';out.mkdir(exist_ok=True)
    for name,rs in [('airflow_task_runs.csv',task_rows),('airflow_dag_runs.csv',run_rows)]:
        with (out/name).open('w',newline='',encoding='utf-8') as f:w=csv.DictWriter(f,fieldnames=rs[0].keys());w.writeheader();w.writerows(rs)
    (out/'idempotency_test.json').write_text(json.dumps({'before_replay':before_replay,'after_replay':after_replay,'passed':True,'airflow_version':airflow.__version__},indent=2))
    print('AIRFLOW VERIFIED: four successful DAG.test runs, 28 task instances, replay identical.',flush=True)
if __name__=='__main__':main()
