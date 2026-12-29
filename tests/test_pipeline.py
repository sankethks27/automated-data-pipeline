"""Integration and failure-injection tests; final shipped data is read-only to tests."""
import csv, json, shutil, tempfile, unittest
from pathlib import Path
from datetime import date
from src.settings import Paths, ROOT, DEFAULT_MONTHS, month_bounds
from src.etl import conn,sha,extract,check_stage,validate,load,MARTS

P=Paths(ROOT)
class TestPipeline(unittest.TestCase):
    def test_month_boundaries(self):
        self.assertEqual(month_bounds('2024-02'),(date(2024,2,1),date(2024,3,1)))
        self.assertEqual(month_bounds('2024-12')[1],date(2025,1,1))
    def test_invalid_month(self):
        for m in ('2024-13','2024-1','../2024-01'):
            with self.assertRaises(ValueError):month_bounds(m)
    def test_source_manifest(self):
        for entry in json.loads((P.root/'data/source_manifest.json').read_text()):
            self.assertEqual(sha(P.root/entry['path']),entry['sha256'],entry['path'])
    def test_complete_source_counts(self):
        with conn() as c:
            counts=[c.execute('SELECT count(*) FROM read_parquet(?)',[str(P.raw_file(m))]).fetchone()[0] for m in DEFAULT_MONTHS]
        self.assertEqual(counts,[56551,53577,57457])
    def test_all_quality_gates(self):
        for m in DEFAULT_MONTHS:
            data=json.loads(P.manifest(m).read_text());self.assertTrue(data['validated'])
            self.assertEqual(len(data['quality_checks']),10)
            self.assertTrue(all(check_stage(m,P,data).values()))
    def test_all_row_reconciliation(self):
        with conn(P.warehouse,read_only=True) as c:
            self.assertEqual(c.execute('SELECT sum(raw_rows),sum(accepted_rows+rejected_rows),count(*) FROM ingestion_partitions').fetchone(),(167585,167585,3))
    def test_unique_fact(self):
        with conn(P.warehouse,read_only=True) as c:
            a,b=c.execute('SELECT count(*),count(DISTINCT trip_id) FROM fact_trip').fetchone()
        self.assertEqual(a,b);self.assertGreater(a,0)
    def test_dimensions(self):
        with conn(P.warehouse,read_only=True) as c:
            self.assertEqual(c.execute('SELECT count(*) FROM dim_date').fetchone()[0],91)
            self.assertEqual(c.execute('SELECT count(*) FROM dim_zone').fetchone()[0],265)
            self.assertEqual(c.execute('SELECT count(*) FROM fact_trip f LEFT JOIN dim_zone z ON f.pickup_location_id=z.location_id LEFT JOIN dim_zone d ON f.dropoff_location_id=d.location_id LEFT JOIN dim_date cal ON CAST(f.pickup_datetime AS DATE)=cal.service_date WHERE z.location_id IS NULL OR d.location_id IS NULL OR cal.service_date IS NULL').fetchone()[0],0)
    def test_marts_match_warehouse(self):
        with conn(P.warehouse,read_only=True) as c:
            n=c.execute('SELECT count(*) FROM fact_trip').fetchone()[0]
            for k in MARTS:self.assertEqual(int(c.execute(f'SELECT sum(accepted_trips) FROM mart_{k}').fetchone()[0]),n,k)
            self.assertEqual(c.execute('SELECT sum(recorded_total_usd) FROM mart_monthly').fetchone(),c.execute('SELECT sum(total_amount) FROM fact_trip').fetchone())
    def test_published_files(self):
        pub=json.loads((P.marts/'publication_manifest.json').read_text())
        self.assertEqual(set(x['name'] for x in pub['exports']),set(MARTS))
        for e in pub['exports']:
            f=P.marts/(e['name']+'.csv');self.assertEqual(sha(f),e['sha256'])
            with f.open(newline='') as h:self.assertEqual(sum(1 for _ in csv.DictReader(h)),e['rows'])
    def test_reasons_reconcile(self):
        for m in DEFAULT_MONTHS:
            d=json.loads(P.manifest(m).read_text());self.assertEqual(sum(d['rejection_reasons'].values()),d['rejected_rows'])
    def test_validated_log(self):
        data=json.loads((P.marts/'warehouse_reconciliation.json').read_text())
        self.assertTrue(data['reconciled']);self.assertEqual(data['fact_trip_rows'],data['unique_trip_ids'])
        self.assertTrue(all(p['reconciled'] for p in data['partitions']))
    def test_actual_airflow_runs(self):
        with (ROOT/'reports/airflow_dag_runs.csv').open() as f:r=list(csv.DictReader(f))
        with (ROOT/'reports/airflow_task_runs.csv').open() as f:t=list(csv.DictReader(f))
        self.assertEqual(len(r),4);self.assertEqual(len(t),28)
        self.assertTrue(all(x['state']=='success' for x in r+t));self.assertEqual(len(set(x['task_id'] for x in t)),7)
    def test_replay(self):
        d=json.loads((ROOT/'reports/idempotency_test.json').read_text());self.assertTrue(d['passed']);self.assertEqual(d['before_replay'],d['after_replay'])

class TestFailureInjection(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(dir=ROOT/'tests');self.addCleanup(self.tmp.cleanup);self.p=Paths(self.tmp.name);self.p.create()
        self.p.config.parent.mkdir(exist_ok=True)
        shutil.copy2(P.config,self.p.config)
        shutil.copy2(P.reference/'taxi_zone_lookup.csv',self.p.reference/'taxi_zone_lookup.csv')
    def stage(self):
        m='2024-01'
        for f in (P.raw_file(m),P.clean_file(m),P.reject_file(m),P.manifest(m),P.root/'data/source_manifest.json'):
            dest=self.p.root/f.relative_to(P.root);shutil.copy2(f,dest)
        return m
    def test_missing_source(self):
        with self.assertRaises(FileNotFoundError):extract('2024-01',self.p)
        self.assertFalse(self.p.warehouse.exists())
    def test_corrupt_source(self):
        m=self.stage()
        with self.p.raw_file(m).open('ab') as f:f.write(b'test corrupt bytes')
        with self.assertRaisesRegex(ValueError,'Source hash mismatch'):extract(m,self.p)
    def test_schema_drift(self):
        with conn() as c:c.execute('COPY (SELECT 1 AS wrong_column) TO ? (FORMAT PARQUET)',[str(self.p.raw_file('2024-01'))])
        with self.assertRaisesRegex(ValueError,'Source schema drift'):extract('2024-01',self.p)
    def test_quality_gate_blocks_load(self):
        m=self.stage();d=json.loads(self.p.config.read_text());d['max_rejection_rate']=0;self.p.config.write_text(json.dumps(d))
        with self.assertRaisesRegex(ValueError,'rejection_rate_below_threshold'):validate(m,self.p)
        with self.assertRaisesRegex(ValueError,'Unvalidated'):load(m,self.p)
        self.assertFalse(self.p.warehouse.exists())
    def test_corrupt_stage_blocks_load(self):
        m=self.stage()
        with self.p.clean_file(m).open('ab') as f:f.write(b'test corrupt bytes')
        with self.assertRaisesRegex(ValueError,'Stage artifact hash mismatch'):load(m,self.p)
        self.assertFalse(self.p.warehouse.exists())
    def test_unvalidated_blocks_load(self):
        m=self.stage();d=json.loads(self.p.manifest(m).read_text());d['validated']=False;self.p.manifest(m).write_text(json.dumps(d))
        with self.assertRaisesRegex(ValueError,'Unvalidated'):load(m,self.p)
        self.assertFalse(self.p.warehouse.exists())

if __name__=='__main__':unittest.main()
