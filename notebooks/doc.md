# Notebooks

Interactive exploration of the lakehouse with PySpark. Notebooks are read-only checks; they never write to the lake.

## Running

The notebook is the Spark **driver**, running in a Jupyter container (the host has no Java/PySpark), and its jobs execute on the compose cluster (`spark-master` + `spark-worker`, `spark://spark-master:7077`). The image (`infra/jupyter/Dockerfile`) is `apache/spark:3.5.3` plus `pyspark==3.5.3`, `delta-spark==3.2.1` and JupyterLab, so driver and cluster share the same Spark and Python (3.8) versions.

The cluster images have no Delta or S3 jars. The driver resolves `delta-spark` and `hadoop-aws` (about 280 MB, mostly the AWS SDK) from Maven Central into the `jupyter-ivy` volume and ships them to the executors, so the cluster needs no changes. Set `SPARK_MASTER=local[*]` (env var for the container) to run in-process instead.

Driver networking: executors connect back to the driver, so the notebook sets `spark.driver.host` to the container IP and pins `spark.driver.port=7001` / `spark.blockManager.port=7002` (reachable inside the compose network; not published to the host). It requests 2 cores and 1 GB per executor to fit the worker (2 cores, 2 GB).

```bash
docker compose --profile notebooks up -d jupyter   # then open http://localhost:8888
```

Login token is `JUPYTER_TOKEN` (default `ais-dev`; see `.env.example`). The port is bound to `127.0.0.1` only. `./notebooks` is mounted at `/workspace/notebooks`, so edits persist on the host.

Headless run (useful as a smoke test; verified on the cluster, completes in about 70 s once the jars are cached):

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

- Only one notebook at a time can hold the worker's 2 cores; a second Spark session will wait for resources (or use `SPARK_MASTER=local[*]`). Stop sessions with `spark.stop()` (last cell).
- The driver ports (7001/7002) are fixed, so two concurrent cluster-mode notebooks will collide.
- Package jars are fetched from Maven Central at runtime, so the first run needs internet access.
- No notebooks yet for silver/gold or the serving DB.
- The Jupyter container also mounts `./batch` and `./tests` read-only, so `silver_transforms` can be imported in a notebook and the Spark unit tests run there (see `batch/doc.md`).
