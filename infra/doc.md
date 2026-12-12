# Infra

Configuration for the supporting services defined in the root `docker-compose.yml`.

## Components

| Path | Purpose | State |
| --- | --- | --- |
| `kafka/` | Topic configs (`ais.raw`, `ais.dlq`) | Topics are currently created inline by the `kafka-init` service in compose; this folder is not used yet |
| `postgres/init.sql` | Runs once on first start: creates the `airflow` database and the `serving` and `analytics` schemas in `ais` | Implemented |
| `pgadmin/servers.json` | Pre-registers the "AIS Postgres" server in pgAdmin (host `postgres`, db `ais`, user `ais`) | Implemented |
| `prometheus/prometheus.yml` | Scrapes Prometheus itself and `kafka-exporter:9308` | Implemented, minimal |
| `grafana/provisioning/` | Data sources (Prometheus, Postgres serving DB, Postgres gold DB) and dashboard provider | Implemented |
| `grafana/make_port_geofences.sh` | Writes port geofence circles (GeoJSON, km radii) to `grafana/maps/`, which Grafana serves at `public/maps/ais/` and both vessel maps draw as a "Port geofences" layer. Gold uses `dim_port.geofence_radius_km` (by harbor size), live uses `GEOFENCE_RADIUS_KM` (default 5) as the streaming job does. Only ports inside the map region (`serving.map_bounds`). Needs Postgres, `analytics.dim_port` and the `grafana-db-role` service to have run; rerun after ports, radii or the map region change. Output is git-ignored | Implemented, SQL not yet run against live data |
| `postgres/grafana_reader.sql` | Read-only role (`GRAFANA_DB_USER`, default `grafana_reader`) that both Grafana Postgres data sources log in as: `SELECT` on `serving` and `analytics` only (plus default privileges, so tables dbt recreates stay readable), no access to the `airflow` DB, `statement_timeout` 15 s. Run on every `up` by the one-shot compose service `grafana-db-role`, which Grafana waits for. Needed because any dashboard viewer can send raw SQL through `/api/ds/query` | Written, not yet run against a live database |
| `postgres/grafana_map_bounds.sql` | Loads `GRAFANA_MAP_BOUNDING_BOXES` (same JSON as `AIS_BOUNDING_BOXES`, default whole world) into `serving.map_bounds`, also run by `grafana-db-role`. The two vessel maps (live and gold) and the port geofences only show what lies inside it; all other panels use the whole feed, so the feed can be worldwide while the maps stay on one region | Written, not yet run against a live database |
| `postgres/serving.sql` | Serving tables for the streaming job (`vessel_latest`, `position_history`, `stream_metrics`, staging); idempotent, also run by the job on start | Implemented |
| `grafana/dashboards/` | Dashboard JSON committed to git | `ais-live.json` ("AIS Live Maritime": map, KPIs, throughput, lag, ports, Kafka); datasource UIDs `serving-db` and `prometheus` are pinned in provisioning. `ais-gold.json` ("AIS Maritime Analytics (Gold)"): batch dashboard over the dbt gold marts in Postgres `analytics` via datasource `gold-db`. It has 6 KPIs, a position-density map, fleet mix, navigational status, busiest ports, arrivals/departures, traffic vs wave height, dwell by category, a port scorecard and tables of longest calls and most active vessels, with Port and Ship category filters. It is a snapshot of the last dbt run, not time-filtered, and its panel SQL was checked against live data (rendering not checked visually). Panels needing completed port calls (dwell by category, average dwell) are empty until vessels have left a geofence. |

## Postgres client (pgAdmin)

Web UI at http://localhost:5050, run in single-user mode (no login screen). The "AIS Postgres" server is pre-registered; enter the value of `POSTGRES_PASSWORD` on first connect. If you change `POSTGRES_USER` in `.env`, update `Username` in `pgadmin/servers.json`.

Variables: `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD`, `PGADMIN_PORT` (see `.env.example`).

## Jupyter (notebooks)

`jupyter/Dockerfile` builds the opt-in `jupyter` service (profile `notebooks`): `apache/spark:3.5.3` + PySpark 3.5.3 + Delta 3.2.1 + JupyterLab, acting as the driver for the compose Spark cluster (`spark://spark-master:7077`, fixed in the notebook; there is no local-mode option) and reading MinIO over S3A. See `notebooks/doc.md`. Variables: `JUPYTER_PORT`, `JUPYTER_TOKEN`. The `.ivy2` directory is created in the image so the `jupyter-ivy` volume inherits `spark` ownership (without it Spark cannot cache packages).

## Spark job service (`bronze-to-silver`)

Opt-in one-shot service in `docker-compose.yml` (profile `jobs`) using `apache/spark:3.5.3`: it runs `spark-submit` in client mode against `spark://spark-master:7077` with `--packages` for Delta and hadoop-aws, mounts `./batch` read-only and shares the `jupyter-ivy` volume as the Ivy cache (`/ivy`). Driver ports are fixed (7001/7002), so it cannot run alongside a cluster-mode notebook. See `batch/doc.md`.

## Azure deployment (single Spot VM)

The whole compose stack runs on one Azure Spot VM; see `docs/decisions.md` for why not managed services.

| Path | Purpose |
| --- | --- |
| `azure/main.bicep` | Resource-group deployment: Spot VM (default `Standard_E2as_v5`, 2 vCPU / 16 GB, eviction = deallocate), Ubuntu 24.04, 64 GB Standard SSD, static public IP with DNS label, NSG (22 from your IP only; 80/443 public for Caddy), a Logic App that starts the VM every 10 min after an eviction (managed identity, Virtual Machine Contributor on the VM only), and an optional monthly budget alert |
| `azure/cloud-init.yml` | First boot: Docker + Compose from Ubuntu packages, 4 GB swap, Docker log rotation, clones the repo to `/opt/ais`, enables `ais-stack.service` (runs the stack on every boot once `/opt/ais/.env` exists) |
| `azure/stack.sh` | Wrapper: `docker compose -f docker-compose.yml -f docker-compose.azure.yml --profile apps --profile streaming ...`; `PROFILES="tools"` adds profiles |
| `../docker-compose.azure.yml` | Override: host ports bound to `127.0.0.1`, `restart: unless-stopped`, Kafka heap 768 MB, `kafka-ui`/`pgadmin` moved to profile `tools`, Grafana root URL and optional anonymous viewer (basic auth off, version hidden), Caddy |
| `caddy/Caddyfile` | HTTPS reverse proxy for Grafana on `SITE_ADDRESS`, automatic Let's Encrypt certificate. Returns 404 for the login and password-reset paths and strips `Authorization`, so nobody signs in from the internet |

Status: written, not yet deployed. `docker compose ... config` of the override is checked; the Bicep has not been compiled or deployed (no Azure CLI on the dev machine).

### Runbook

```bash
az login
az group create -n rg-ais -l swedencentral
az deployment group create -g rg-ais -f infra/azure/main.bicep \
  -p sshPublicKey="$(cat ~/.ssh/id_ed25519.pub)" sshSourceCidr=<your-ip>/32 dnsLabel=<unique-label> \
     alertEmail=<you@example.com>          # optional budget alert (default 40 USD/month)
# outputs: grafanaUrl, sshCommand, fqdn. Wait ~5 min for cloud-init (check: ssh in, `cloud-init status --wait`).

# Secrets: copy a filled .env (never commit it). On the VM it must also set
#   HOST_PROJECT_DIR=/opt/ais   SITE_ADDRESS=<fqdn>   GRAFANA_MAP_BOUNDING_BOXES=<the region the maps show>
#   (AIS_BOUNDING_BOXES unset = whole-world feed; set a region instead if the VM can't keep up)
#   GRAFANA_DB_PASSWORD=<random>   (Grafana's read-only DB role; compose refuses to start without it)
scp .env azureuser@<fqdn>:/opt/ais/.env
ssh azureuser@<fqdn> 'sudo systemctl start ais-stack && /opt/ais/infra/azure/stack.sh ps'
```

- **Admin UIs** are bound to localhost on the VM; tunnel them, e.g. `ssh -L 8085:localhost:8085 -L 9001:localhost:9001 -L 8080:localhost:8080 azureuser@<fqdn>` for Airflow, MinIO and Spark. Kafka UI / pgAdmin: `PROFILES=tools infra/azure/stack.sh up` first.
- **Grafana admin:** sign in through the tunnel only (`ssh -L 3000:localhost:3000 ...`, then http://localhost:3000); the public site has no login page. Use a long random `GRAFANA_ADMIN_PASSWORD`.
- **Airflow DAGs** start paused; unpause `ingest_ports`, `ingest_weather`, `silver_to_gold` once in the UI.
- **Update:** `cd /opt/ais && git pull && infra/azure/stack.sh up`.
- **Stop on purpose:** disable the Logic App first (`az logic workflow update -g rg-ais -n ais-spot-restarter --state Disabled`), then `az vm deallocate -g rg-ais -n ais-vm`. Otherwise it is restarted within 10 min.
- **Tear down everything:** `az group delete -n rg-ais`.
- **Size/region:** if Spot capacity for `Standard_E2as_v5` is short, try `-p vmSize=Standard_D4as_v5` or another region. Non-Spot: `-p useSpot=false`.

### Cost (approximate, check the Azure pricing calculator for your region)

VM Spot E2as_v5 ~10-25 USD/month (varies by region and over time), 64 GB Standard SSD ~5, Standard public IP ~3.7, Logic App cents, egress small. Total roughly 20-35 USD/month.

### Gaps and risks

- **Eviction is a hard stop:** Azure gives ~30 s notice and the stack is not shut down cleanly. Postgres and Kafka recover from their logs; the stream job resumes from its checkpoint. Data during the gap is lost from aisstream (no replay upstream).
- **Single disk:** all data (Kafka, MinIO lake, Postgres) is on the OS disk and is deleted with the VM. There are no backups.
- `!override` in the compose override needs Compose >= 2.24.4; check `docker compose version` on the VM.
- The budget's `budgetStartDate` defaults to the current month; on a redeploy in a later month pass the original value, as the start date of an existing budget may not be changeable.
- **Anonymous viewers can still run any `SELECT`** on `serving` and `analytics` through `/api/ds/query` (Grafana sends panel SQL from the browser). The read-only role limits that to reading data that is public on the dashboards anyway, and the timeout limits heavy queries. Grafana's shared (public) dashboards would only run the saved panel queries, but change the embed URLs.
- The Airflow scheduler still mounts the Docker socket (see `docs/decisions.md`); it is not exposed publicly.

## Known gaps

- `init.sql` only runs on a fresh `postgres-data` volume; schema changes need a migration or `docker compose down -v`.
- The Spark worker is sized 4 cores / 4g for the streaming job plus batch job; the Docker VM needs the memory.
- The Postgres username in `servers.json` is hardcoded to `ais`.
