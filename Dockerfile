FROM apache/airflow:2.11.0-python3.12
RUN pip install --no-cache-dir --no-deps duckdb==1.3.2
COPY --chown=airflow:root weather /opt/airflow/weather
ENV PYTHONPATH=/opt/airflow
