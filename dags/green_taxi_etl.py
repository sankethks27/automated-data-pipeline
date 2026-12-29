"""Monthly TaskFlow DAG. Every XCom is small metadata; Parquet stays on disk."""
from datetime import timedelta
from pathlib import Path
import os,sys
import pendulum
from airflow.decorators import dag,task
from airflow.operators.python import get_current_context
PROJECT=Path(__file__).resolve().parents[1]
if str(PROJECT) not in sys.path:sys.path.insert(0,str(PROJECT))
@dag(dag_id='green_taxi_monthly_etl',schedule='@monthly',start_date=pendulum.datetime(2024,1,1,tz='UTC'),catchup=False,max_active_runs=1,max_active_tasks=1,
     default_args={'owner':'data_engineering','retries':2,'retry_delay':timedelta(minutes=5),'retry_exponential_backoff':True},
     tags=['portfolio','etl','duckdb','nyc-tlc'],description='Monthly source-to-warehouse ETL with quarantine and reconciliation')
def green_taxi_etl():
    @task
    def resolve_partition():
        from src.settings import month_bounds
        from src.etl import config
        from src.settings import standard_paths
        ctx=get_current_context();conf=ctx['dag_run'].conf or {}
        lag=config(standard_paths())['schedule_processing_lag_months']
        month=conf.get('month') or ctx['data_interval_end'].subtract(months=lag).strftime('%Y-%m')
        month_bounds(month)
        download=conf.get('allow_download',os.environ.get('PIPELINE_ALLOW_DOWNLOAD','0')=='1')
        if not isinstance(download,bool):raise ValueError('allow_download must be a JSON Boolean')
        return {'month':month,'run_id':ctx['run_id'],'allow_download':download}
    @task
    def extract_source(meta):
        from src.etl import extract
        return {**meta,'extracted':extract(meta['month'],run_id=meta['run_id'],allow_download=meta['allow_download'])}
    @task
    def transform_and_quarantine(meta):
        from src.etl import transform
        transform(meta['month'],run_id=meta['run_id'],extracted=meta['extracted'])
        return {'month':meta['month'],'run_id':meta['run_id']}
    @task
    def quality_gate(meta):
        from src.etl import validate
        validate(meta['month'],run_id=meta['run_id']);return meta
    @task
    def load_warehouse(meta):
        from src.etl import load
        load(meta['month'],run_id=meta['run_id']);return meta
    @task
    def publish_marts(meta):
        from src.etl import publish
        publish(meta['month'],run_id=meta['run_id']);return meta
    @task
    def reconcile_warehouse(meta):
        from src.etl import reconcile
        return reconcile(meta['month'],run_id=meta['run_id'])
    reconcile_warehouse(publish_marts(load_warehouse(quality_gate(transform_and_quarantine(extract_source(resolve_partition()))))))
dag_instance=green_taxi_etl()
