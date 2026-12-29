# Operations runbook

## Trigger and troubleshoot
1. Use CLI run or Airflow DAG trigger. Prefer the explicit month string and allow_download false when working with the bundled partitions.
2. Resolve partition: validates YYYY-MM, defaults to interval end minus 2 months for scheduled execution. Set PIPELINE_ALLOW_DOWNLOAD=1 only when authorized to fetch new public data; data can be missing or revised and schema can change.
3. Extract: missing data, empty source, checksum mismatch, differing schema, duplicated zone keys block downstream execution.
4. Transform: records first failure reason, writes clean/rejected Parquet by atomic file replacement and then manifest. Inspect quarantine using DuckDB read_parquet.
5. Quality gate: no warehouse writes on failure. Inspect reason breakdown, source and .json manifest. Fix source or contract; do not merely raise threshold to make a red gate green.
6. Load: validated stage checked again. Transactional delete+insert single partition; exact count and total verified before commit. Failure rolls back fact changes. Do not concurrently run CLI and scheduler.
7. Publish and reconcile: all marts derived from committed warehouse; checksum CSV exports, verify counts and Decimal totals. Each file replaced atomically, not entire collection; retry publication if interruption occurs.

## Failure recovery
- missing source: use bundled months or retrieve official new file via explicit allow_download. Do not rename a different month's data.
- source hash mismatch: restore original from the project ZIP. If TLC legitimately revises archive, establish new version and update source manifest after independent validation.
- schema drift: version contract; update SQL and tests, inspect types and added columns; never ignore automatically.
- quality threshold: examine rejected raw records and rule definitions; collaborate with data owner before policy changes.
- stage checksum mismatch: rerun extract/transform/validate; do not edit manifest to bypass integrity.
- load conflict: close Jupyter/DuckDB editors or other writers. Rerun the same month. Compare partition audit and warehouse reconciliation.
- CSV output interrupted: rerun the DAG or CLI partition, which safely replaces the month and republishes.

## Scheduling and portability
Airflow test mode executes real tasks and writes metadata, but does not exercise actual scheduled execution, distributed workers, work queues, executor fault injection, or retries over a long-running service. The files work offline once dependencies are installed; optional future months require network. Config is pinned to DuckDB 1.4.3 and Airflow 2.11.0. Native Windows uses standalone Python, Linux/WSL2 for Airflow. A local single-writer DuckDB/SQLite architecture is a teaching setup, not a production SLA.

Timestamps in operational logs are actual UTC timestamps; DAG logical date identifies an interval, not wall-clock runtime. Airflow DAG.test task start/duration can be missing; do not infer durations from logical dates. ETL stage elapsed_seconds is measured by time.monotonic in logs; report uses these actual measurements. Runs elapsed_seconds in airflow_dag_runs.csv is the measured whole DAG.test call including overhead.

## Interview / resume prompts
- Designed a partitioned, idempotent monthly ETL using Python, SQL, Parquet, DuckDB and Airflow TaskFlow.
- Reconciled 167,585 genuine NYC Green Taxi records; 158,382 analytical rows, 9,203 quarantined.
- Applied checksum verification, explicit schema contract, 30 quality assertions, transaction-protected warehouse loading and SQL dimensional marts.
- Verified four genuine DAG.test runs, 28 task successes and stable replay fingerprint; 20 automated tests including deliberate failure cases.
- Discuss why source-row identity is version-specific, how to extend for schema evolution, late/revised files, an immutable catalog, more robust publication, SLA/alerting, and distributed orchestration.
