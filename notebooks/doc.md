# Notebooks

Interactive exploration of the lakehouse with PySpark. Notebooks are read-only checks; they never write to the lake.

## Running

Spark runs in **local mode inside a Jupyter container** (the host has no Java/PySpark). The image (`infra/jupyter/Dockerfile`) is `apache/spark:3.5.3` plus `pyspark==3.5.3`, `delta-spark==3.2.1` and JupyterLab. On first use Spark downloads `delta-spark` and `hadoop-aws` jars (about 280 MB, mostly the AWS SDK) into the `jupyter-ivy` volume; later runs reuse them.

```bash
docker compose --profile notebooks up -d jupyter   # then open http://localhost:8888
```

Login token is `JUPYTER_TOKEN` (default `ais-dev`; see `.env.example`). The port is bound to `127.0.0.1` only. `./notebooks` is mounted at `/workspace/notebooks`, so edits persist on the host.

Headless run (useful as a smoke test):

```bash
docker compose --profile notebooks run --rm --no-deps jupyter \
  jupyter nbconvert --to markdown --execute --stdout notebooks/00_exploration.ipynb
```

## Notebooks

| Notebook | Purpose |
| --- | --- |
| `00_exploration.ipynb` | Health checks for the bronze tables: inventory (rows, Delta version, files, size, partitions); `ais_raw` volume per day and Kafka partition, message-type mix, duplicates, Kafka-to-bronze latency, chattiest MMSIs, latest messages; `ports_wpi` / `ports_unlocode` snapshots, harbour sizes, countries, missing UN/LOCODE and coordinates; `weather_marine` coverage (all-null inland ports) with the highest forecast waves per port. Tables that are not loaded yet are skipped with a message. |

## Conventions

- Keep notebooks committed **without outputs** (clear before committing); the data in them is local and changes constantly.
- Reads go through Spark's Delta reader on `s3a://bronze/<table>`. Batch tables hold append-only snapshots, so use the `latest_snapshot()` helper (max `fetched_at`) unless you want history.
- The session config (Delta extension, S3A to MinIO with path-style access) is the one cell to copy into new notebooks; credentials come from the container's `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.

## Findings from the first run (2026-11-14)

- `ais_raw`: about 14.8k rows over 6 partitions, 0 duplicates. **Latency averaged ~55 minutes** because the consumer was started long after the producer and was draining a backlog, so this metric measures backlog, not steady-state delay.
- `ais_raw` contains 2 `SubscriptionConfirmation` messages (one per producer connection). They are control messages, not AIS data, and should be filtered or routed away.
- `ports_wpi`: 3,807 ports per snapshot but **only 3,805 distinct `record_key`s**, so two WPI port numbers appear twice in the source. 459 ports have no UN/LOCODE; all have coordinates.
- `weather_marine`: 20 of 100 large-harbour locations are all-null (inland or river ports).
- Batch tables already hold more than one snapshot each (re-runs append), which is why `latest_snapshot()` matters.

## Known gaps

- Spark runs in local mode, not on the `spark-master`/`spark-worker` cluster.
- Package jars are fetched from Maven Central at runtime, so the first run needs internet access.
- No notebooks yet for silver/gold or the serving DB.
