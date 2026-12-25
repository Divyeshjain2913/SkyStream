FROM apache/airflow:2.10.4-python3.11

USER root
RUN mkdir -p /opt/airflow/tmp/skystream /opt/airflow/src /opt/airflow/sql \
    && chown -R airflow:root /opt/airflow/tmp /opt/airflow/src /opt/airflow/sql

USER airflow

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

# Install only pipeline runtime dependencies; keep Airflow's pinned ecosystem intact
RUN pip install --no-cache-dir \
    requests==2.32.3 \
    psycopg2-binary==2.9.10 \
    python-dotenv==1.0.1

COPY --chown=airflow:root src/ /opt/airflow/src/
COPY --chown=airflow:root sql/ /opt/airflow/sql/
COPY --chown=airflow:root dags/ /opt/airflow/dags/

ENV PYTHONPATH="/opt/airflow"
