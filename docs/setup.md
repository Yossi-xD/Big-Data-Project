# Setup (detailed)

This expands on the root [`README.md`](../README.md) quickstart with more detail
and troubleshooting. Read the README first if you just want the fastest path to
a running system.

## Prerequisites

- Docker Desktop (or Docker Engine + Compose v2) with at least ~4GB RAM assigned
  (~8GB if you're also bringing up the bonus `/datahub` stack). On
  Windows/Mac, the Docker Desktop app has to actually be **running** (its
  tray icon settled on "Engine running") before any `docker compose`/`docker
  network` command works -- otherwise they fail with a
  `dockerDesktopLinuxEngine` / "cannot connect to the Docker daemon" error.
- Ports free on the host: `9000`, `9001` (MinIO), `8181` (Iceberg REST), `4040`
  (Spark UI), `29092` (Kafka, host-reachable listener), `8085` (Kafka UI),
  `8080` (Airflow UI). Bonus: `8090` (DataHub GMS -- not `8080`, which Airflow
  already owns), `9002` (DataHub UI).
- Internet access on first run: Docker Hub pulls, plus Spark resolving the Kafka
  connector jar (`spark.jars.packages`) the first time any streaming job runs
  (cached afterwards in the `ivy2_cache` volume).

## Bring-up order

The three components are independent Compose projects that share one Docker
network. Bring them up in this order so dependents don't race ahead of what
they depend on:

```bash
docker network create bigdata_net

docker compose -f processing/docker-compose.yml up -d --build
docker compose -f streaming/docker-compose.yml up -d --build
docker compose -f orchestration/docker-compose.yml up -d --build

# optional bonus: data lineage tracking with DataHub
docker compose -f datahub/docker-compose.yml up -d
```

`--build` is only strictly required the first time (or after editing a
Dockerfile / anything under `processing/jobs`); subsequent `up -d` calls reuse
the built images. `/datahub` doesn't need `--build` -- it only uses published
images. Give DataHub's `datahub-gms` 1-2 minutes to pass its health check
before expecting `run_datahub_lineage` to succeed; see
[`datahub/README.md`](../datahub/README.md).

## Verifying each layer

**MinIO** -- open http://localhost:9001 (user `admin`, password `password12345`).
You should see a `warehouse` bucket with `bronze/`, `silver/`, `gold/` prefixes
(created by the one-shot `mc-init` container).

**Iceberg + Spark** -- run the infra smoke test, which creates the three
namespaces and writes/reads back one throwaway table:

```bash
docker exec spark-iceberg spark-submit /opt/processing/jobs/_smoke_test.py
```

You should see the row printed back, and a new `infra_smoke_test` object appear
under `warehouse/bronze/` in the MinIO console.

**Kafka** -- confirm the topic exists and watch messages arrive:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders_stream --from-beginning --max-messages 5
```

Or open Kafka UI at http://localhost:8085 and browse the `orders_stream` topic
visually -- this is the easiest way to see late-arriving messages (compare
`event_time` vs `ingestion_time` in the payload).

**Airflow** -- open http://localhost:8080 (user/password `admin`/`admin`). Both
`main_pipeline_dag` and `stream_ingestion_dag` are visible but **created
paused** (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"`) so they don't
auto-trigger a run before `processing`/`streaming` are actually up -- unpause
each from the UI once MinIO, the Iceberg REST catalog, and Kafka are healthy.
All ten `main_pipeline_dag` tasks (bronze through the gold aggregates, the
required SQL quality checks, and the bonus Great Expectations and DataHub
lineage tasks) and the `stream_ingestion_dag` task have their job scripts in
`/processing/jobs` and should succeed end-to-end. If `/datahub` isn't running,
`run_datahub_lineage` still succeeds -- it just logs that it skipped, rather
than failing the DAG over an optional component (see
[`datahub/README.md`](../datahub/README.md)).

**DataHub UI** (bonus) -- open http://localhost:9002 (user/password
`datahub`/`datahub`). After `run_datahub_lineage` has run at least once,
search for any table (e.g. `fact_orders`) and open its **Lineage** tab to see
the bronze -> silver -> gold graph, or its **Schema** tab for the real column
list read off Iceberg.

## Rebuilding after job changes

Job scripts under `processing/jobs/` are baked into the `processing-spark`
image at build time, not bind-mounted, so both the long-lived container and
every Airflow-launched ephemeral container run from the same, predictable
image. After adding/editing a job script:

```bash
docker compose -f processing/docker-compose.yml build spark-iceberg
```

No DAG changes are needed for this -- just re-trigger the run in Airflow.

## Troubleshooting

- **`docker: network bigdata_net not found`** -- run
  `docker network create bigdata_net` before bringing up any component.
- **Airflow tasks stuck / DockerOperator can't connect to the daemon** -- on
  Linux, ensure `airflow-scheduler` can reach `/var/run/docker.sock` (the
  compose file already runs that service as `root` to sidestep group
  permissions; if your daemon socket lives elsewhere, adjust the bind mount in
  `orchestration/docker-compose.yml`).
- **First streaming job run is slow / needs internet** -- expected: it's
  resolving `spark-sql-kafka-0-10` via Ivy. Subsequent runs reuse the
  `ivy2_cache` Docker volume.
- **Tearing everything down**: `docker compose -f <file> down` per component
  (`-v` additionally to drop volumes / start from a clean warehouse), then
  optionally `docker network rm bigdata_net`.
- **`run_datahub_lineage` logs "Can't reach DataHub GMS" and succeeds anyway**
  -- expected if `/datahub` isn't running, or hasn't finished its health
  check yet (`docker ps` should show `datahub-gms` as `healthy`). This task
  is intentionally allowed to no-op instead of failing; see
  [`datahub/README.md`](../datahub/README.md).
