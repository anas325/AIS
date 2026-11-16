FROM apache/airflow:2.10.4

# - apache-airflow-providers-docker: DockerOperator runs the Spark silver job and dbt as sibling containers.
# - the rest are the dependencies of ingestion/batch/*.py, which the DAGs run in-process.
# Airflow itself is repeated in the install so pip cannot upgrade or downgrade it.
RUN pip install --no-cache-dir \
    "apache-airflow==2.10.4" \
    apache-airflow-providers-docker==3.14.1 \
    deltalake==1.6.6 \
    arro3-core==0.9.1 \
    httpx==0.28.1 \
    python-dotenv==1.2.4
