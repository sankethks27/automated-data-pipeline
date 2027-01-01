# Phase 21 • Project 23 — Automated Data Pipeline

## Mermaid-Daiagram-Flow-Chart

<img width="1412" height="1618" alt="image" src="https://github.com/user-attachments/assets/c2cf6e0e-ac5a-4e3b-8c4c-760b8ec1eaff" />

## Project Results

### Apache Airflow DAG

![Airflow DAG](reports/figures/10_automated_data_pipeline_overview.png)

## Live Dashboard

[Launch Automated Data Pipeline Dashboard](https://sanketh-automated-data-pipeline.streamlit.app/)

Built with Python, Streamlit, DuckDB, SQL and Apache Airflow.

**Build a reliable monthly transportation analytics warehouse rather than a one-time data-cleaning notebook.**

## Business problem
A city mobility analyst receives monthly Green Taxi trip files. They need fresh, consistent trip counts, service patterns, recorded monetary totals, pickup areas, and an audit trail. Manual spreadsheet ingestion is error-prone, particularly when a month is reprocessed. This project implements reproducible Python + SQL ETL with Apache Airflow, partitioned Parquet, a transactional DuckDB dimensional warehouse, quality gates, quarantine, metadata, and published analytical marts.

## Actual verified results

| Partition | Raw rows | Accepted | Quarantined | Recorded accepted trip total (USD) |
|---|---:|---:|---:|---:|
| 2024-01 | 56,551 | 53,512 | 3,039 | 1,190,903.03 |
| 2024-02 | 53,577 | 50,588 | 2,989 | 1,139,752.09 |
| 2024-03 | 57,457 | 54,282 | 3,175 | 1,237,768.57 |
| Total | 167,585 | 158,382 | 9,203 | 3,568,423.69 |

- 3/3 complete source months reconciled, 30/30 applied checks passed, 20/20 unit/integration/failure-injection tests passed.
- 4 actual Airflow 2.11.0 `DAG.test()` runs, all 28 task instances succeeded. January was replayed: count, exact monetary total, ordered trip-ID SHA-256 unchanged.
- 7 analytical marts plus partition audit, 3 dimension tables, 1 fact table, load audit and history. All shipped data is genuine except a tiny deliberately invalid fixture generated only by the failure-injection test.
- 10 figures and a notebook with real executed outputs. Raw source files, lookup, original official data dictionary, silver Parquet files, quarantine, gold DuckDB and CSV exports are included.
- Run mode was actual local Airflow task execution, not a continuously deployed scheduler/cluster. Docker configuration is provided but was not executed. No external credentials or paid services required.

## Data provenance
NYC Taxi & Limousine Commission (TLC) [official trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). The original unmodified 2024 Jan, Feb, Mar Green Taxi Parquet files and official taxi zone lookup and dictionary PDF are stored in `data/raw` and `data/reference`. `data/source_manifest.json` records download URLs, bytes and SHA-256 hashes. See [NYC open data terms and FAQ](https://opendata.cityofnewyork.us/faq/). Credit NYC TLC when building portfolio work from these files. TLC data is provider-reported; not all fields are validated by TLC.

## Start here (no downloads of datasets needed)
1. Extract the entire ZIP to one directory.
2. Open `reports/Automated_Data_Pipeline.html` in a browser for executed results, or the dashboard in `reports/figures/10_automated_data_pipeline_overview.png`.
3. Open `data/marts/monthly.csv` and `reports/pipeline_results.csv` in Excel, or query the included DuckDB.
4. Follow the Windows or Linux steps below to rerun.

### Windows 10/11 PowerShell: standalone Python ETL and Jupyter
Install Python **3.12** from python.org with the Python launcher. From the extracted folder:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m src.etl status
.\.venv\Scripts\python.exe -m src.etl run-all
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m jupyter lab
```

Using the full path avoids PowerShell activation restrictions and the common "jupyter is not recognized" error. Select the Python environment's kernel; start Jupyter from the project directory and open the notebook. `python -m src.etl run --month 2024-02` runs one month. The standalone ETL is the same implementation used by the Airflow DAG. Stop Jupyter or any open DuckDB writer before running another pipeline. Read-only connections should also be closed before a write.

### Apache Airflow: Linux, WSL2, or Docker (Airflow does not support native Windows)
Use WSL2 Ubuntu with Python 3.12 (e.g. Ubuntu 24.04) or native Linux. Place the project inside your Linux home directory for reliable file handling. Install python3.12-venv if needed. In the extracted directory:

```bash
python3.12 -m venv .airflowvenv
source .airflowvenv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-airflow.txt --constraint config/airflow-constraints-3.12.txt
# DuckDB is an ETL dependency; install newer pinned version separately because
# the upstream Airflow constraints list duckdb 1.2.2.
python -m pip install duckdb==1.4.3
export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
airflow db migrate
python scripts/run_airflow_demo.py
airflow standalone
```

Open http://localhost:8080 and use the local admin credentials printed by Airflow (never commit them). Find DAG `green_taxi_monthly_etl`, use Graph view and Grid view, and trigger with config `{"month":"2024-02","allow_download":false}`. Alternatively stop standalone and run:

```bash
airflow dags test green_taxi_monthly_etl 2024-05-01 --conf '{"month":"2024-02","allow_download":false}'
```

Avoid concurrent CLI writes/DAG tests and scheduler runs; a single local DuckDB writer is assumed. The included demonstration manually replays a month to validate idempotency. Airflow is pinned to the demonstrated version for reproducibility, not a current production-version recommendation. Official documentation: https://airflow.apache.org/docs/apache-airflow/2.11.0/

### Optional Docker workflow
Install Docker Desktop with WSL2 backend or Docker Engine. In the project directory run `docker compose up --build`, and open http://localhost:8080. To run the DAG test script separately, stop the standalone container first, then run `docker compose run --rm --entrypoint python airflow scripts/run_airflow_demo.py` after an Airflow metadata DB has been initialized, or use the UI triggers. Docker configuration is an untested portability option. The mounted folder must permit writes by the image's airflow user (UID 50000 by default); prefer a user-owned copy with appropriate group permissions rather than chmod 777. Use `docker compose down` to stop it.

### Generate updated reporting files
After performing the Airflow demo in its own environment, run in the ordinary ETL Python environment:

```bash
python -m unittest discover -s tests -v > reports/test_results.txt 2>&1
python -m src.report
python -m src.build_notebook
```

The verified reports packaged here are a dated snapshot; rerunning ETL changes operational timestamps/load history. Generate new reporting files explicitly when refreshing. The existing benchmark checks intentionally target the bundled three-month snapshot, not arbitrary additional partitions.

## Pipeline architecture

```text
Official monthly Parquet files + zone CSV
        |
  Resolve -> Extract -> Transform -> Quality gate -> Load -> Publish -> Reconcile
        |                  |                 |         |          |
      SHA256         Silver Parquet       fail fast    Gold       CSV marts
                      + quarantine                    DuckDB     + SHA manifests
```

- **Bronze:** unmodified original files; immutable checksums for included sources; optional HTTPS ingest for missing months only.
- **Silver:** typed, deduplicated, partition-specific Parquet; original rejected rows with reason and source row.
- **Gold:** star-like fact/dim warehouse, decimal monetary totals, partition audit, load history and analytical views.
- **Orchestration:** seven ordered TaskFlow tasks, retries (2, exponential backoff), monthly schedule, processing lag, no catchup, one active run / task, JSON XCom metadata only.
- **Idempotency:** transactional partition replacement, not append; validated stage hashes are checked again before load; counts/amounts verified before commit.
- **Observability:** structured JSONL ETL events, actual Airflow log/task exports, quality CSV, publication SHA manifest, run fingerprint. Errors raise exceptions and block downstream tasks. Local logs include operational paths and timestamps but no credentials.

## Data rules and interpretation
The source's 20 fields are checked for exact field-name set; casting core analysis columns is explicit. Pickup must be in source month, drop-off later and duration at most 1,440 minutes, trip distance positive and at most 200 miles, nonnegative numeric fare and total, known pickup/drop-off zones, and no repeated exact source-field record. Primary reason is first matched rule. These are project choices, not TLC-defined invalid-trip determinations. Negative fares may be reversals; zero distance trips can be valid operational events. Original records are preserved and quarantined rather than silently discarded. The 25% rejection limit is configurable and a teaching policy, not an industry mandate.

Recorded trip total is source `total_amount` on accepted trips, **not** driver income, profit or all taxi revenue. Source timestamps are local naive wall clock; DST can distort duration. `passenger_count`, payment and other noncore fields may be missing; do not substitute zero without business agreement. Source zone unknown codes are retained when recognized in lookup. Payment mapping follows supplied dictionary. See detailed dictionary and runbook in docs.

## Folder map

| Path | Contents |
|---|---|
| `data/raw` | 3 original complete official monthly Parquet files |
| `data/reference` | Official taxi-zone CSV and green taxi dictionary PDF |
| `data/staging` | 3 cleaned Parquet partitions |
| `data/quarantine` | 3 raw-rejected Parquet partitions with primary reason |
| `data/manifests` | Per-partition counts, SHA-256, validation checks |
| `data/warehouse` | Ready-to-query DuckDB database |
| `data/marts` | 7 CSV marts, partition audit, publication and reconciliation manifests |
| `src` | Python ETL, reporting, notebook generation and settings |
| `sql` | Transformation, schema, mart views and practice queries |
| `dags` / `scripts` | TaskFlow Airflow DAG and actual replay verification |
| `tests` | 20 tests, including six isolated failure tests |
| `config` | Quality rules, schedule lag, upstream Airflow constraints |
| `notebooks` | Executed Jupyter notebook |
| `reports` | HTML, 10 figures, results, tests and actual log evidence |
| `docs` | Data dictionary, operations runbook, portfolio talking points |
| `requirements*.txt`, `Dockerfile`, `docker-compose.yml` | Environments and optional deployment |

## Future work
Object storage/versioned ingestion, PostgreSQL or managed orchestration metadata, multi-worker-safe warehouse, schema-contract versioning, transactional publication of the entire set of CSVs, alerts and SLA dashboard, secure secrets, role-based UI, monitoring, CI/CD and independent operational data-quality approval. Local files and SQLite metadata are appropriate for a portfolio demo, not multi-user production.
