"""Generate reproducible audit files and figures from actual warehouse / run logs."""
import json
from pathlib import Path
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.ticker import StrMethodFormatter
from .settings import ROOT,DEFAULT_MONTHS
from .etl import conn
R=ROOT/'reports';F=R/'figures';M=ROOT/'data/marts'
F.mkdir(parents=True,exist_ok=True)
BLUE='#2363A4';TEAL='#168A7B';ORANGE='#D98D39';INK='#182F46'
plt.rcParams.update({'font.family':'DejaVu Sans','font.size':10,'axes.spines.top':False,'axes.spines.right':False,'axes.labelcolor':INK,'axes.titleweight':'bold','axes.titlelocation':'left','figure.facecolor':'white','axes.facecolor':'white','savefig.facecolor':'white','axes.grid':True,'grid.alpha':.18,'axes.axisbelow':True})
def read(n):return pd.read_csv(M/(n+'.csv'),keep_default_na=False)
def save(fig,n):
    fig.tight_layout(pad=2.0);fig.savefig(F/n,dpi=145,bbox_inches='tight');plt.close(fig)
def fmt(ax):ax.yaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
def main():
    monthly=read('monthly');daily=read('daily');borough=read('pickup_borough');hour=read('hourly');payment=read('payment')
    manifests=[json.loads((ROOT/'data/manifests'/f'{m}.json').read_text()) for m in DEFAULT_MONTHS]
    audit=pd.DataFrame([{k:d[k] for k in ['month','raw_rows','accepted_rows','rejected_rows','rejection_rate','total_amount_usd','validated']} for d in manifests]);audit['passed_checks']=[sum(d['quality_checks'].values()) for d in manifests];audit['rejection_pct']=audit.rejection_rate*100
    audit.to_csv(R/'pipeline_results.csv',index=False)
    dq=pd.DataFrame([{'month':d['month'],'check':k,'passed':v} for d in manifests for k,v in d['quality_checks'].items()]);dq.to_csv(R/'data_quality_checks.csv',index=False)
    reasons=pd.DataFrame([{'month':d['month'],'reason':k,'rows':v} for d in manifests for k,v in d['rejection_reasons'].items()]);reasons.to_csv(R/'quarantine_reasons.csv',index=False)
    sums=reasons.groupby('reason').rows.sum().sort_values()
    events=pd.read_json(R/'logs/pipeline_events.jsonl',lines=True);tasks=events[(events.run_id.str.startswith('manual__',na=False))&(events.status=='success')][['run_id','month','stage','started_utc','finished_utc','elapsed_seconds']]
    tasks.to_csv(R/'etl_stage_timings.csv',index=False)
    timing=tasks.groupby('stage').elapsed_seconds.mean().reindex(['extract','transform','validate','load','publish','reconcile'])
    with conn(ROOT/'data/warehouse/taxi_analytics.duckdb',read_only=True) as c:
        c.sql('SELECT * FROM pipeline_load_history ORDER BY loaded_at_utc').df().to_csv(R/'warehouse_load_history.csv',index=False)
        c.sql('SELECT table_name, estimated_size FROM duckdb_tables() WHERE NOT internal ORDER BY table_name').df().to_csv(R/'warehouse_tables.csv',index=False)
    def dataflow(ax):
        ax.axis('off')
        labels=['Resolve\npartition','Extract\nParquet','Transform &\nquarantine','Quality\ngate','Load\nDuckDB','Publish\nmarts','Reconcile']
        for i,label in enumerate(labels):
            x=.07+i*.143
            ax.text(x,.5,label,ha='center',va='center',fontsize=10,color='white',weight='bold',bbox=dict(boxstyle='round,pad=.6',facecolor=BLUE if i<4 else TEAL,edgecolor='none'),transform=ax.transAxes)
            if i<6:ax.annotate('',xy=(x+.09,.5),xytext=(x+.065,.5),xycoords=ax.transAxes,arrowprops={'arrowstyle':'->','color':'#778B9B','lw':1.5})
        ax.set_title('Airflow TaskFlow DAG • monthly partition',color=INK,pad=8)
    fig,ax=plt.subplots(figsize=(12,2.1));dataflow(ax);save(fig,'01_pipeline_architecture.png')
    def counts(ax):
        ax.bar(audit.month,audit.accepted_rows,color=TEAL,label='Accepted')
        ax.bar(audit.month,audit.rejected_rows,bottom=audit.accepted_rows,color=ORANGE,label='Quarantined')
        ax.set_title('Raw rows reconciled by month');ax.set_ylabel('Rows');fmt(ax);ax.legend(frameon=True,facecolor='white',framealpha=.95,loc='lower right')
        ax.set_ylim(0,audit.raw_rows.max()*1.13)
        for i,r in audit.iterrows():ax.text(i,r.raw_rows+500,f'{r.raw_rows:,}',ha='center',fontsize=9)
    def rejection(ax):
        ax.barh(sums.index.str.replace('_',' ').str.title(),sums,color=ORANGE);ax.set_title('Primary quarantine reason');ax.set_xlabel('Rows');ax.xaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'));ax.set_xlim(0,sums.max()*1.18)
        for i,v in enumerate(sums):ax.text(v+sums.max()*.015,i,f'{v:,}',va='center',fontsize=9)
    def day(ax):
        t=pd.to_datetime(daily.service_date);ax.plot(t,daily.accepted_trips,lw=1.3,color=BLUE,label='Daily');ax.plot(t,daily.accepted_trips.rolling(7,min_periods=1).mean(),color=TEAL,lw=2,label='7-day average');ax.set_title('Accepted daily pickups');ax.set_ylabel('Trips');fmt(ax);ax.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=4,maxticks=6));ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %d'));ax.legend(frameon=False,fontsize=9)
    def hourly(ax):
        ax.bar(hour.pickup_hour,hour.accepted_trips,color=BLUE);ax.set_title('Pickup hour (local source time)');ax.set_xlabel('Hour');ax.set_ylabel('Trips');fmt(ax);ax.set_xticks([0,4,8,12,16,20,23])
    def boroughs(ax):
        b=borough.sort_values('accepted_trips');ax.barh(b.borough,b.accepted_trips,color=TEAL);ax.set_title('Accepted trips by pickup borough');ax.set_xlabel('Trips');ax.xaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
    def pay(ax):
        p=payment.sort_values('accepted_trips');ax.barh(p.payment_label,p.accepted_trips,color=BLUE);ax.set_title('Recorded payment codes');ax.set_xlabel('Trips');ax.xaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
    def total(ax):
        ax.bar(monthly.source_month,monthly.recorded_total_usd/1e6,color=TEAL);ax.set_title('Recorded trip totals');ax.set_ylabel('Million USD');ax.set_ylim(0,max(monthly.recorded_total_usd/1e6)*1.25)
        for i,r in monthly.iterrows():ax.text(i,r.recorded_total_usd/1e6+.03,f'${r.recorded_total_usd/1e6:.2f}M',ha='center')
    def elapsed(ax):
        ax.barh(timing.index[::-1],timing[::-1],color=BLUE);ax.set_title('Mean ETL function elapsed time');ax.set_xlabel('Seconds • four test runs')
    charts=[(counts,'02_partition_reconciliation.png'),(rejection,'03_quarantine_reasons.png'),(day,'04_daily_pickups.png'),(hourly,'05_hourly_pickups.png'),(boroughs,'06_pickup_boroughs.png'),(pay,'07_payment_mix.png'),(total,'08_recorded_total.png'),(elapsed,'09_stage_elapsed.png')]
    for fn,name in charts:
        fig,ax=plt.subplots(figsize=(9,4.2));fn(ax);save(fig,name)
    runs=pd.read_csv(R/'airflow_dag_runs.csv');airflow_tasks=pd.read_csv(R/'airflow_task_runs.csv');success_runs=int((runs.state=='success').sum());success_tasks=int((airflow_tasks.state=='success').sum())
    import re
    test_log=(R/'test_results.txt').read_text();test_match=re.search(r'Ran (\d+) tests?',test_log);passed_tests=int(test_match.group(1)) if test_match and test_log.rstrip().endswith('OK') else None
    fig=plt.figure(figsize=(15,13),layout='constrained')
    gs=fig.add_gridspec(5,2,height_ratios=[.8,1.1,2.3,2.3,2.3])
    ax=fig.add_subplot(gs[0,:]);ax.axis('off')
    ax.text(0,.85,'NYC GREEN TAXI | AUTOMATED DATA PIPELINE',fontsize=20,weight='bold',color=INK,transform=ax.transAxes)
    ax.text(0,.48,'JAN–MAR 2024 • Complete official monthly files • Airflow 2.11.0 + DuckDB 1.4.3',fontsize=11,color='#4C6073',transform=ax.transAxes)
    ax.text(0,.05,f"{audit.raw_rows.sum():,} raw rows      {audit.accepted_rows.sum():,} accepted      {audit.rejected_rows.sum():,} quarantined      {success_tasks} / {len(airflow_tasks)} Airflow tasks",fontsize=14,weight='bold',color=TEAL,transform=ax.transAxes)
    dataflow(fig.add_subplot(gs[1,:]))
    for a,(fn,_) in zip([fig.add_subplot(gs[i,j]) for i in range(2,5) for j in range(2)], [charts[k] for k in [0,1,2,4,3,7]]):fn(a)
    fig.savefig(F/'10_automated_data_pipeline_overview.png',dpi=140,bbox_inches='tight');plt.close(fig)
    summary={'raw_rows':int(audit.raw_rows.sum()),'accepted_rows':int(audit.accepted_rows.sum()),'quarantined_rows':int(audit.rejected_rows.sum()),'rejection_pct':float(100*audit.rejected_rows.sum()/audit.raw_rows.sum()),'recorded_total_usd':round(float(monthly.recorded_total_usd.sum()),2),'quality_checks_passed':int(dq.passed.sum()),'dag_runs_successful':success_runs,'task_instances_successful':success_tasks,'automated_tests_passed':passed_tests}
    (R/'summary.json').write_text(json.dumps(summary,indent=2))
    print(summary)
if __name__=='__main__':main()
