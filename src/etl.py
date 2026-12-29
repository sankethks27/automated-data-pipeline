"""Monthly extract, transform, validate, transactional load, publish, reconcile."""
import argparse,functools,hashlib,json,os,shutil,time,uuid,urllib.request
from pathlib import Path
from datetime import datetime,timezone
import duckdb
from .settings import ROOT,Paths,standard_paths,SOURCE_URL,ZONE_URL,COLUMNS,DEFAULT_MONTHS,month_bounds,quote
FACT_COLUMNS=['trip_id','source_month','source_sha256','source_row','vendor_id','pickup_datetime','dropoff_datetime','store_and_fwd_flag','rate_code_id','pickup_location_id','dropoff_location_id','passenger_count','trip_distance','fare_amount','extra','mta_tax','tip_amount','tolls_amount','ehail_fee','improvement_surcharge','total_amount','payment_type','trip_type','congestion_surcharge','duration_minutes']
def utc():return datetime.now(timezone.utc).isoformat()
def sha(p):
    h=hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()
def atomic_json(p,data):
    p=Path(p);tmp=p.with_name(p.name+'.'+uuid.uuid4().hex+'.tmp')
    tmp.write_text(json.dumps(data,indent=2,default=str),encoding='utf-8');os.replace(tmp,p)
def sqlfile(n):return (ROOT/'sql'/n).read_text(encoding='utf-8')
def config(paths):
    c=json.loads((paths.config if paths.config.exists() else ROOT/'config/pipeline.json').read_text())
    for k in ('max_trip_miles','max_duration_minutes','max_rejection_rate'):
        if not isinstance(c[k],(int,float)) or isinstance(c[k],bool):raise ValueError('Invalid numeric config '+k)
    if not 0<=c['max_rejection_rate']<=1 or not 0<c['max_trip_miles']<=10000 or not 0<c['max_duration_minutes']<=100000:raise ValueError('Invalid quality config')
    return c
def conn(db=':memory:',read_only=False):
    c=duckdb.connect(str(db),read_only=read_only);c.execute('SET threads=2');return c
def rows(c,q,params=None):
    cur=c.execute(q,params or []);names=[x[0] for x in cur.description];return [dict(zip(names,r)) for r in cur.fetchall()]
def logged(stage):
    def deco(fn):
        @functools.wraps(fn)
        def wrapped(month,paths=None,run_id=None,**kw):
            paths=paths or standard_paths();month_bounds(month);paths.create();run_id=run_id or str(uuid.uuid4());st=time.monotonic()
            event={'stage':stage,'month':month,'run_id':run_id,'started_utc':utc()}
            try:
                result=fn(month,paths=paths,run_id=run_id,**kw);event.update(status='success',summary=result);return result
            except Exception as e:
                event.update(status='failed',error_type=type(e).__name__,error=str(e)[:1000]);raise
            finally:
                event.update(finished_utc=utc(),elapsed_seconds=round(time.monotonic()-st,3))
                with (paths.logs/'pipeline_events.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(event,default=str)+'\n')
                print(json.dumps({k:v for k,v in event.items() if k!='summary'},default=str),flush=True)
        return wrapped
    return deco
def verify_hash(paths,p):
    h=sha(p);m=paths.root/'data/source_manifest.json'
    if m.exists():
        rel=p.relative_to(paths.root).as_posix()
        expected=next((r['sha256'] for r in json.loads(m.read_text()) if r['path']==rel),None)
        if expected and h!=expected:raise ValueError('Source hash mismatch: '+p.name)
    return h
def download(url,p):
    tmp=p.with_name(p.name+'.'+uuid.uuid4().hex+'.part')
    try:
        with urllib.request.urlopen(url,timeout=120) as src,tmp.open('wb') as dst:shutil.copyfileobj(src,dst)
        if tmp.stat().st_size<8:raise ValueError('Downloaded source is empty')
        os.replace(tmp,p)
    finally:tmp.unlink(missing_ok=True)
def zones(c,paths):
    z=paths.reference/'taxi_zone_lookup.csv';verify_hash(paths,z)
    c.execute('CREATE TEMP TABLE zone_lookup AS SELECT TRY_CAST(LocationID AS INTEGER) location_id,CAST(Borough AS VARCHAR) borough,CAST("Zone" AS VARCHAR) AS "zone",CAST(service_zone AS VARCHAR) service_zone FROM read_csv_auto('+quote(z)+',header=true)')
    count,distinct,nonnull=c.execute('SELECT count(*),count(DISTINCT location_id),count(location_id) FROM zone_lookup').fetchone()
    if not count or count!=distinct or count!=nonnull:raise ValueError('Zone keys must be unique and non-null')
    return count
@logged('extract')
def extract(month,paths=None,run_id=None,allow_download=False):
    p=paths.raw_file(month);z=paths.reference/'taxi_zone_lookup.csv'
    for file,url in [(p,SOURCE_URL.format(month=month)),(z,ZONE_URL)]:
        if not file.exists():
            if not allow_download:raise FileNotFoundError(f'Missing {file.name}; enable downloads explicitly for new monthly partitions')
            download(url,file)
    h=verify_hash(paths,p)
    with conn() as c:
        cols=[r[0] for r in c.execute('DESCRIBE SELECT * FROM read_parquet(?)',[str(p)]).fetchall()]
        if set(cols)!=set(COLUMNS):raise ValueError(f'Source schema drift: missing={sorted(set(COLUMNS)-set(cols))}, extra={sorted(set(cols)-set(COLUMNS))}')
        n=c.execute('SELECT count(*) FROM read_parquet(?)',[str(p)]).fetchone()[0];zn=zones(c,paths)
        if not n:raise ValueError('Empty source partition')
    return {'month':month,'source_sha256':h,'raw_rows':n,'bytes':p.stat().st_size,'columns':cols,'zone_count':zn,'zone_sha256':sha(z)}
@logged('transform')
def transform(month,paths=None,run_id=None,extracted=None):
    if not extracted:raise ValueError('Extract metadata required')
    p=paths.raw_file(month);h=verify_hash(paths,p)
    if h!=extracted['source_sha256'] or verify_hash(paths,paths.reference/'taxi_zone_lookup.csv')!=extracted['zone_sha256']:raise ValueError('Input changed after extract')
    start,end=month_bounds(month);cf=config(paths);clean,rej=paths.clean_file(month),paths.reject_file(month)
    ct=clean.with_name(clean.stem+'.'+uuid.uuid4().hex+'.tmp.parquet');rt=rej.with_name(rej.stem+'.'+uuid.uuid4().hex+'.tmp.parquet')
    try:
        with conn() as c:
            zones(c,paths);c.execute('CREATE TEMP VIEW input_raw AS SELECT * FROM read_parquet('+quote(p)+',file_row_number=true)')
            q=sqlfile('transform.sql').replace('__START__',str(start)).replace('__END__',str(end)).replace('__MAX_DURATION__',str(cf['max_duration_minutes'])).replace('__MAX_MILES__',str(cf['max_trip_miles']))
            c.execute(q)
            c.execute('CREATE TEMP TABLE clean AS SELECT sha256('+quote(h)+" || ':' || CAST(source_row AS VARCHAR)) trip_id,"+quote(month)+' source_month,'+quote(h)+' source_sha256,'+','.join(FACT_COLUMNS[3:])+' FROM classified WHERE rejection_reason IS NULL')
            c.execute('CREATE TEMP TABLE rejected AS SELECT r.*,'+quote(month)+' source_month,t.source_row,t.rejection_reason FROM input_raw r JOIN classified t ON r.file_row_number+1=t.source_row WHERE t.rejection_reason IS NOT NULL')
            n,a,b=c.execute("SELECT count(*),count(*) FILTER(WHERE rejection_reason IS NULL),count(*) FILTER(WHERE rejection_reason IS NOT NULL) FROM classified").fetchone()
            if n!=extracted['raw_rows'] or n!=a+b:raise ValueError('Row reconciliation failed')
            reasons=dict(c.execute('SELECT rejection_reason,count(*) FROM classified WHERE rejection_reason IS NOT NULL GROUP BY 1 ORDER BY 1').fetchall())
            total=c.execute('SELECT coalesce(sum(total_amount),0) FROM clean').fetchone()[0]
            c.execute('COPY (SELECT * FROM clean ORDER BY source_row) TO '+quote(ct)+" (FORMAT PARQUET,COMPRESSION ZSTD)")
            c.execute('COPY (SELECT * FROM rejected ORDER BY source_row) TO '+quote(rt)+" (FORMAT PARQUET,COMPRESSION ZSTD)")
        os.replace(ct,clean);os.replace(rt,rej)
        m={**extracted,'accepted_rows':a,'rejected_rows':b,'rejection_reasons':reasons,'rejection_rate':b/n,'total_amount_usd':str(total),'clean_sha256':sha(clean),'quarantine_sha256':sha(rej),'transform_run_id':run_id,'transformed_at_utc':utc(),'validated':False}
        atomic_json(paths.manifest(month),m);return m
    finally:ct.unlink(missing_ok=True);rt.unlink(missing_ok=True)
def check_stage(month,paths,m):
    if m['month']!=month:raise ValueError('Manifest month mismatch')
    cf=config(paths);start,end=month_bounds(month)
    if verify_hash(paths,paths.raw_file(month))!=m['source_sha256'] or verify_hash(paths,paths.reference/'taxi_zone_lookup.csv')!=m['zone_sha256']:raise ValueError('Source/reference changed after transform')
    if sha(paths.clean_file(month))!=m['clean_sha256'] or sha(paths.reject_file(month))!=m['quarantine_sha256']:raise ValueError('Stage artifact hash mismatch')
    with conn() as c:
        zones(c,paths)
        c.execute('CREATE TEMP VIEW valid_rows AS SELECT * FROM read_parquet('+quote(paths.clean_file(month))+')')
        c.execute('CREATE TEMP VIEW rejected_rows AS SELECT * FROM read_parquet('+quote(paths.reject_file(month))+')')
        a,ids,sr,total=c.execute('SELECT count(*),count(DISTINCT trip_id),count(DISTINCT source_row),coalesce(sum(total_amount),0) FROM valid_rows').fetchone()
        b,rsr=c.execute('SELECT count(*),count(DISTINCT source_row) FROM rejected_rows').fetchone()
        n,unique,lo,hi=c.execute('SELECT count(*),count(DISTINCT source_row),min(source_row),max(source_row) FROM (SELECT source_row FROM valid_rows UNION ALL SELECT source_row FROM rejected_rows)').fetchone()
        bad=c.execute('''SELECT count(*) FROM valid_rows v LEFT JOIN zone_lookup p ON v.pickup_location_id=p.location_id LEFT JOIN zone_lookup d ON v.dropoff_location_id=d.location_id
          WHERE v.source_month<>? OR v.source_sha256<>? OR v.pickup_datetime < ? OR v.pickup_datetime >= ? OR v.dropoff_datetime<=v.pickup_datetime OR v.duration_minutes<=0 OR v.duration_minutes>? OR v.trip_distance<=0 OR v.trip_distance>? OR NOT isfinite(v.trip_distance) OR v.fare_amount<0 OR v.total_amount<0 OR p.location_id IS NULL OR d.location_id IS NULL''',[month,m['source_sha256'],start,end,cf['max_duration_minutes'],cf['max_trip_miles']]).fetchone()[0]
        reasons=dict(c.execute('SELECT rejection_reason,count(*) FROM rejected_rows GROUP BY 1').fetchall())
    return {'raw_equals_clean_plus_quarantine':a+b==m['raw_rows'],'stage_counts_match_manifest':a==m['accepted_rows'] and b==m['rejected_rows'],'accepted_nonempty':a>0,'unique_clean_trip_id':a==ids==sr,'unique_rejected_source_row':b==rsr,'complete_source_row_coverage':n==unique==m['raw_rows'] and lo==1 and hi==m['raw_rows'],'quality_rules_hold':bad==0,'rejection_reasons_match':reasons==m['rejection_reasons'],'rejection_rate_below_threshold':b/max(1,n)<=cf['max_rejection_rate'],'decimal_total_matches':str(total)==m['total_amount_usd']}
@logged('validate')
def validate(month,paths=None,run_id=None):
    m=json.loads(paths.manifest(month).read_text());checks=check_stage(month,paths,m);m['quality_checks']=checks;m['validated']=all(checks.values());m['validation_run_id']=run_id;m['validated_at_utc']=utc();atomic_json(paths.manifest(month),m)
    if not m['validated']:raise ValueError('Data quality gate failed: '+', '.join(k for k,v in checks.items() if not v))
    return {'month':month,'checks':checks,'validated':True,'passed_checks':sum(checks.values())}
@logged('load')
def load(month,paths=None,run_id=None):
    m=json.loads(paths.manifest(month).read_text())
    if not m.get('validated') or not all(check_stage(month,paths,m).values()):raise ValueError('Unvalidated or changed stage; refusing warehouse load')
    with conn(paths.warehouse) as c:
        c.execute(sqlfile('warehouse.sql'));zones(c,paths);start,end=month_bounds(month);c.begin()
        try:
            previous=c.execute('SELECT count(*) FROM fact_trip WHERE source_month=?',[month]).fetchone()[0]
            c.execute('DELETE FROM dim_zone');c.execute('INSERT INTO dim_zone SELECT * FROM zone_lookup')
            c.execute('DELETE FROM dim_payment');c.executemany('INSERT INTO dim_payment VALUES (?,?)',[(1,'Credit card'),(2,'Cash'),(3,'No charge'),(4,'Dispute'),(5,'Unknown'),(6,'Voided trip')])
            c.execute('INSERT OR IGNORE INTO dim_date SELECT d::DATE,year(d),month(d),day(d),dayname(d) FROM generate_series(?::DATE, ?::DATE - INTERVAL 1 DAY, INTERVAL 1 DAY) t(d)',[start,end])
            c.execute('DELETE FROM fact_trip WHERE source_month=?',[month])
            c.execute('INSERT INTO fact_trip ('+','.join(FACT_COLUMNS)+') SELECT '+','.join(FACT_COLUMNS)+' FROM read_parquet(?)',[str(paths.clean_file(month))])
            count,total=c.execute('SELECT count(*),sum(total_amount) FROM fact_trip WHERE source_month=?',[month]).fetchone()
            if count!=m['accepted_rows'] or str(total)!=m['total_amount_usd']:raise ValueError('Load count or monetary reconciliation failed')
            bad=c.execute('''SELECT count(*) FROM fact_trip f LEFT JOIN dim_zone p ON f.pickup_location_id=p.location_id LEFT JOIN dim_zone d ON f.dropoff_location_id=d.location_id LEFT JOIN dim_date cal ON CAST(f.pickup_datetime AS DATE)=cal.service_date WHERE p.location_id IS NULL OR d.location_id IS NULL OR cal.service_date IS NULL''').fetchone()[0]
            if bad:raise ValueError('Dimension relationships not valid')
            c.execute('DELETE FROM ingestion_partitions WHERE source_month=?',[month]);t=datetime.now(timezone.utc).replace(tzinfo=None)
            c.execute('INSERT INTO ingestion_partitions VALUES (?,?,?,?,?,?,?,?,?,?)',[month,m['source_sha256'],m['raw_rows'],m['accepted_rows'],m['rejected_rows'],m['clean_sha256'],m['quarantine_sha256'],m['total_amount_usd'],t,run_id])
            c.execute('INSERT INTO pipeline_load_history VALUES (?,?,?,?,?,?,?)',[run_id,month,m['source_sha256'],previous,count,m['rejected_rows'],t])
            c.execute(sqlfile('marts.sql'));c.commit()
        except Exception:c.rollback();raise
    return {'month':month,'previous_rows':previous,'inserted_rows':count,'recorded_total_usd':str(total),'idempotent_strategy':'transactional replace of source_month'}
MARTS={'monthly':'source_month','daily':'service_date','pickup_borough':'accepted_trips DESC,borough','pickup_zone':'accepted_trips DESC,location_id','payment':'accepted_trips DESC,payment_label','hourly':'pickup_hour','routes':'accepted_trips DESC,pickup_borough,dropoff_borough'}
@logged('publish')
def publish(month,paths=None,run_id=None):
    exports=[]
    with conn(paths.warehouse,read_only=True) as c:
        for name,order in MARTS.items():
            dest=paths.marts/f'{name}.csv';tmp=dest.with_name(dest.name+'.'+uuid.uuid4().hex+'.tmp')
            try:
                c.execute(f'COPY (SELECT * FROM mart_{name} ORDER BY {order}) TO '+quote(tmp)+" (FORMAT CSV,HEADER true)");os.replace(tmp,dest)
            finally:tmp.unlink(missing_ok=True)
            exports.append({'name':name,'rows':c.execute(f'SELECT count(*) FROM mart_{name}').fetchone()[0],'sha256':sha(dest)})
        dest=paths.marts/'partition_audit.csv';tmp=dest.with_name(dest.name+'.tmp')
        try:c.execute('COPY (SELECT * FROM ingestion_partitions ORDER BY source_month) TO '+quote(tmp)+" (FORMAT CSV,HEADER true)");os.replace(tmp,dest)
        finally:tmp.unlink(missing_ok=True)
    atomic_json(paths.marts/'publication_manifest.json',{'run_id':run_id,'published_utc':utc(),'exports':exports});return {'month':month,'exports':len(exports)}
@logged('reconcile')
def reconcile(month,paths=None,run_id=None):
    with conn(paths.warehouse,read_only=True) as c:
        rr=rows(c,'''SELECT p.source_month,p.raw_rows,p.accepted_rows,p.rejected_rows,coalesce(f.fact_count,0) fact_rows,p.total_amount_usd,coalesce(f.fact_total,0) fact_total,p.raw_rows=p.accepted_rows+p.rejected_rows AND p.accepted_rows=coalesce(f.fact_count,0) AND p.total_amount_usd=coalesce(f.fact_total,0) reconciled
          FROM ingestion_partitions p LEFT JOIN (SELECT source_month,count(*) fact_count,sum(total_amount) fact_total FROM fact_trip GROUP BY 1) f USING(source_month) ORDER BY 1''')
        total=c.execute('SELECT count(*),coalesce(sum(total_amount),0) FROM fact_trip').fetchone();unique=c.execute('SELECT count(DISTINCT trip_id) FROM fact_trip').fetchone()[0];npart=c.execute('SELECT count(DISTINCT source_month) FROM fact_trip').fetchone()[0]
        msum=c.execute('SELECT coalesce(sum(accepted_trips),0),coalesce(sum(recorded_total_usd),0) FROM mart_monthly').fetchone()
    if not rr or not all(r['reconciled'] for r in rr) or len(rr)!=npart or total[0]!=unique or total!=msum:raise ValueError('Warehouse reconciliation failed')
    publication=json.loads((paths.marts/'publication_manifest.json').read_text())
    for x in publication['exports']:
        if sha(paths.marts/f"{x['name']}.csv")!=x['sha256']:raise ValueError('Mart export hash mismatch')
    result={'partitions':rr,'fact_trip_rows':total[0],'unique_trip_ids':unique,'recorded_total_usd':str(total[1]),'reconciled':True};atomic_json(paths.marts/'warehouse_reconciliation.json',result);return json.loads(json.dumps(result,default=str))
def run(month,paths=None,run_id=None,allow_download=False):
    paths=paths or standard_paths();run_id=run_id or f'cli-{uuid.uuid4().hex[:12]}'
    e=extract(month,paths,run_id,allow_download=allow_download);transform(month,paths,run_id,extracted=e);validate(month,paths,run_id);load(month,paths,run_id);publish(month,paths,run_id);return reconcile(month,paths,run_id)
def main():
    p=argparse.ArgumentParser();p.add_argument('command',choices=['run','run-all','status']);p.add_argument('--month',default='2024-01');p.add_argument('--allow-download',action='store_true');p.add_argument('--root',type=Path);a=p.parse_args();paths=Paths(a.root) if a.root else standard_paths()
    if a.command=='status':print((paths.marts/'warehouse_reconciliation.json').read_text());return
    for month in DEFAULT_MONTHS if a.command=='run-all' else [a.month]:print(json.dumps(run(month,paths,allow_download=a.allow_download),indent=2,default=str))
if __name__=='__main__':main()
