FROM apache/airflow:2.11.0-python3.12
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.11.0" "duckdb==1.4.3"
WORKDIR /opt/project
ENV PYTHONPATH=/opt/project
ENV PIPELINE_PROJECT_ROOT=/opt/project
