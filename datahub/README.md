# `/datahub` -- bonus: data lineage tracking

Brings up [DataHub](https://datahubproject.io/) for the assignment's "data
lineage tracking with DataHub" bonus component. Optional: the three required
components (`orchestration`, `streaming`, `processing`) don't depend on it,
and `processing/jobs/datahub_lineage.py` (the last task in
`main_pipeline_dag`) skips itself if it isn't running instead of failing the
pipeline.

## Bring-up

```bash
docker network create bigdata_net   # if you haven't already, for the required stack
docker compose -f datahub/docker-compose.yml up -d
```

Takes 1-2 minutes for `datahub-gms` to pass its health check (it waits on
MySQL + OpenSearch + its own Kafka broker + a one-shot schema/index bootstrap
job, `datahub-system-update`, to finish first). Check with:

```bash
docker ps --filter name=datahub
```

## Where to look

| What | URL | Credentials |
|---|---|---|
| DataHub UI | http://localhost:9002 | `datahub` / `datahub` |
| GMS REST API | http://localhost:8090 | - |

GMS is mapped to host port **8090**, not its usual 8080 -- Airflow's
webserver already owns 8080 in this project (see
`orchestration/docker-compose.yml`). Nothing internal to DataHub is affected;
containers on `bigdata_net` still reach it at `datahub-gms:8080`.

Once `run_datahub_lineage` has run at least once (manually via
`docker exec spark-iceberg spark-submit /opt/processing/jobs/datahub_lineage.py`,
or by letting `main_pipeline_dag` reach its last task), search for any table
in the UI -- e.g. `fact_orders`, `dim_store`, `agg_store_performance` -- and
open:

- **Schema** tab: the real column names/types, read live off the Iceberg
  catalog via Spark.
- **Lineage** tab: the bronze -> silver -> gold graph, including the
  `orders_stream` Kafka topic and the two landing CSVs as the ultimate
  sources.

## What this compose file is (and isn't)

Adapted from the official `datahub docker quickstart` output (`datahub` CLI,
`acryl-datahub==1.1.0.4` -- generated with
`docker compose -f datahub/docker-compose.yml config` after running the CLI
once), trimmed down to just what lineage browsing needs:

- Dropped the `datahub-actions` service (Slack/tag-propagation automation --
  unused here, one less JVM container).
- Dropped the `${HOME}/.aws` and `${HOME}/.datahub` bind mounts (plugin/AWS-SSO
  extensions this project doesn't use, and a cross-platform `${HOME}`
  portability risk on Windows).
- Dropped the CLI's `profiles:` tags. Without them, every service here starts
  on a plain `docker compose up -d`, matching how every other compose file in
  this project works (the CLI normally uses profiles to pick a subset of
  services depending on which flags you pass it).
- Pinned the image tag (`v1.5.0.6`) instead of an unset `${DATAHUB_VERSION}`.
- Moved off the CLI's own `datahub_network` onto this project's shared
  `bigdata_net`, and remapped GMS's host port 8080 -> 8090 (see above).
- Dropped host-port publishing for `mysql`/`opensearch`/`kafka-broker`:
  nothing outside this compose file needs to reach them directly.

Verified against this project's actual Iceberg tables: `datahub_lineage.py`
was run against a live pipeline and its output (schema + lineage for all 24
datasets) was confirmed via GMS's REST API before this was wired into
`main_pipeline_dag`.

## Resource note

DataHub is the heaviest thing in this repo -- budget roughly 4-5GB of RAM for
`datahub-gms` + `datahub-opensearch` + `datahub-mysql` +
`datahub-kafka-broker` + `datahub-frontend` together, on top of whatever the
three required components are already using. If you're tight on memory, skip
this compose file entirely -- see the "optional" note above.
