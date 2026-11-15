FROM python:3.12-slim

# dbt-duckdb pulls in a compatible dbt-core and duckdb; pin it so builds are reproducible.
RUN pip install --no-cache-dir dbt-duckdb==1.9.4

# DuckDB extensions (httpfs, delta) are downloaded on first run into $HOME/.duckdb,
# which sits on the dbt-state volume so they are only fetched once.
ENV HOME=/dbt_state \
    DBT_PROFILES_DIR=/dbt \
    DBT_TARGET_PATH=/dbt_state/target \
    DBT_LOG_PATH=/dbt_state/logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

WORKDIR /dbt
ENTRYPOINT ["dbt"]
CMD ["build"]
