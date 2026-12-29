from pathlib import Path
import os,re
from datetime import date
from dataclasses import dataclass
ROOT=Path(__file__).resolve().parents[1]
SOURCE_URL='https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_{month}.parquet'
ZONE_URL='https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv'
COLUMNS=['VendorID','lpep_pickup_datetime','lpep_dropoff_datetime','store_and_fwd_flag','RatecodeID','PULocationID','DOLocationID','passenger_count','trip_distance','fare_amount','extra','mta_tax','tip_amount','tolls_amount','ehail_fee','improvement_surcharge','total_amount','payment_type','trip_type','congestion_surcharge']
DEFAULT_MONTHS=['2024-01','2024-02','2024-03']
def month_bounds(month):
    if not isinstance(month,str) or not re.fullmatch(r'20\d\d-(0[1-9]|1[0-2])',month):raise ValueError('Month must be YYYY-MM in the 2000s')
    y,m=map(int,month.split('-'));return date(y,m,1),date(y+(m==12),m%12+1,1)
def quote(s):return "'"+str(s).replace("'","''")+"'"
@dataclass
class Paths:
    root:Path=ROOT
    def __post_init__(self):self.root=Path(self.root).resolve()
    @property
    def raw(self):return self.root/'data/raw'
    @property
    def reference(self):return self.root/'data/reference'
    @property
    def staging(self):return self.root/'data/staging'
    @property
    def quarantine(self):return self.root/'data/quarantine'
    @property
    def manifests(self):return self.root/'data/manifests'
    @property
    def marts(self):return self.root/'data/marts'
    @property
    def warehouse(self):return self.root/'data/warehouse/taxi_analytics.duckdb'
    @property
    def logs(self):return self.root/'reports/logs'
    @property
    def config(self):return self.root/'config/pipeline.json'
    def create(self):
        for p in [self.raw,self.reference,self.staging,self.quarantine,self.manifests,self.marts,self.warehouse.parent,self.logs]:p.mkdir(parents=True,exist_ok=True)
    def raw_file(self,month):month_bounds(month);return self.raw/f'green_tripdata_{month}.parquet'
    def clean_file(self,month):month_bounds(month);return self.staging/f'green_clean_{month}.parquet'
    def reject_file(self,month):month_bounds(month);return self.quarantine/f'green_rejected_{month}.parquet'
    def manifest(self,month):month_bounds(month);return self.manifests/f'{month}.json'
def standard_paths():return Paths(Path(os.environ.get('PIPELINE_PROJECT_ROOT',ROOT)))
