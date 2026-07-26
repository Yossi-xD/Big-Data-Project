"""Bonus: data lineage tracking with DataHub.

Registers every bronze/silver/gold Iceberg table (plus the three raw sources
that feed bronze: the Kafka topic and the two landing CSVs) as a DataHub
dataset, with real column schemas read straight off the Iceberg catalog via
Spark, and wires up upstream-lineage edges that mirror this pipeline's actual
bronze -> silver -> gold job graph (see processing/jobs/README.md and
docs/architecture.md for the same graph in prose/diagram form).

Runs last in main_pipeline_dag.py, after both quality-check layers, so
lineage reflects the latest successful run. Talks to DataHub's GMS over
its REST ingestion API (see /datahub/docker-compose.yml) -- no Iceberg-side
change, this job only reads.

DataHub is a bonus component, deployed from its own, separate compose file
(/datahub/docker-compose.yml) -- unlike Great Expectations, it isn't baked
into every processing-spark container. So the *required* pipeline must not
break if someone brings up only the three required compose files and never
starts /datahub: if GMS isn't reachable, this job logs why and exits 0
instead of failing the DAG.
"""

from __future__ import annotations

import time

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter
from datahub.metadata.schema_classes import (
    AuditStampClass,
    BooleanTypeClass,
    DateTypeClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StringTypeClass,
    TimeTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from pyspark.sql import SparkSession
from pyspark.sql import types as T


GMS_SERVER = "http://datahub-gms:8080"
ENV = "PROD"
ICEBERG_PLATFORM = "iceberg"

# (platform, name, description) for the raw sources that feed bronze --
# these have no Iceberg table/Spark schema of their own.
SOURCE_DATASETS = [
    (
        "kafka",
        "orders_stream",
        "Real-time Food Delivery orders, replayed by "
        "streaming/producer/orders_producer.py.",
    ),
    (
        "s3",
        "landing/reviews.csv",
        "Raw Store Reviews batch file -- the project's late-arrival "
        "source (review_time trails ingestion_time by hours/days).",
    ),
    (
        "s3",
        "landing/traffic_sample.csv",
        "Raw Traffic batch sample file (20,000-row reproducible sample, "
        "see processing/data_prep/create_traffic_sample.py).",
    ),
]

# table_name -> (description, [(platform, name), ...])
# Upstreams with platform=None are other lake.* tables in this same dict.
ICEBERG_TABLES = {
    "lake.bronze.reviews_raw": (
        "Reviews, loaded as-is from the landing CSV.",
        [("s3", "landing/reviews.csv")],
    ),
    "lake.bronze.traffic_raw": (
        "Traffic observations, loaded as-is from the landing CSV.",
        [("s3", "landing/traffic_sample.csv")],
    ),
    "lake.bronze.orders_stream_raw": (
        "Orders drained from the orders_stream Kafka topic.",
        [("kafka", "orders_stream")],
    ),
    "lake.silver.reviews_clean": (
        "Reviews passing validation.",
        [(None, "lake.bronze.reviews_raw")],
    ),
    "lake.silver.reviews_rejected": (
        "Reviews failing validation.",
        [(None, "lake.bronze.reviews_raw")],
    ),
    "lake.silver.traffic_clean": (
        "Traffic observations passing validation.",
        [(None, "lake.bronze.traffic_raw")],
    ),
    "lake.silver.traffic_rejected": (
        "Traffic observations failing validation.",
        [(None, "lake.bronze.traffic_raw")],
    ),
    "lake.silver.orders_clean": (
        "Orders passing validation, with the 48h late-arrival flag.",
        [(None, "lake.bronze.orders_stream_raw")],
    ),
    "lake.silver.orders_rejected": (
        "Orders failing validation.",
        [(None, "lake.bronze.orders_stream_raw")],
    ),
    "lake.silver.review_store_map": (
        "Persistent review_address -> store_id assignment.",
        [(None, "lake.silver.orders_clean"), (None, "lake.silver.reviews_clean")],
    ),
    "lake.silver.store_road_segment_map": (
        "Persistent road_segment_id -> store_id assignment.",
        [(None, "lake.silver.orders_clean"), (None, "lake.silver.traffic_clean")],
    ),
    "lake.silver.store_reference": (
        "Conformed store profile, the source dim_store is built from.",
        [
            (None, "lake.silver.orders_clean"),
            (None, "lake.silver.reviews_clean"),
            (None, "lake.silver.review_store_map"),
        ],
    ),
    "lake.silver.reviews_enriched": (
        "Reviews joined to their assigned store_id.",
        [(None, "lake.silver.reviews_clean"), (None, "lake.silver.review_store_map")],
    ),
    "lake.silver.traffic_enriched": (
        "Traffic observations joined to their assigned store_id.",
        [
            (None, "lake.silver.traffic_clean"),
            (None, "lake.silver.store_road_segment_map"),
        ],
    ),
    "lake.gold.dim_date": (
        "Calendar dimension spanning every date seen across the three sources.",
        [
            (None, "lake.silver.orders_clean"),
            (None, "lake.silver.reviews_enriched"),
            (None, "lake.silver.traffic_enriched"),
        ],
    ),
    "lake.gold.dim_road_segment": (
        "Road segment dimension.",
        [(None, "lake.silver.traffic_enriched")],
    ),
    "lake.gold.dim_store": (
        "Store dimension, SCD Type 2.",
        [(None, "lake.silver.store_reference")],
    ),
    "lake.gold.fact_orders": (
        "Order fact.",
        [(None, "lake.silver.orders_clean"), (None, "lake.gold.dim_store")],
    ),
    "lake.gold.fact_customer_reviews": (
        "Review fact.",
        [(None, "lake.silver.reviews_enriched"), (None, "lake.gold.dim_store")],
    ),
    "lake.gold.fact_traffic_observations": (
        "Traffic observation fact.",
        [
            (None, "lake.silver.traffic_enriched"),
            (None, "lake.gold.dim_store"),
            (None, "lake.gold.dim_road_segment"),
        ],
    ),
    "lake.gold.agg_store_performance": (
        "Per-store rollup of delivery, review, and traffic metrics.",
        [
            (None, "lake.gold.dim_store"),
            (None, "lake.gold.fact_orders"),
            (None, "lake.gold.fact_customer_reviews"),
            (None, "lake.gold.fact_traffic_observations"),
        ],
    ),
}

SPARK_TYPE_MAP = [
    (T.BooleanType, BooleanTypeClass),
    (T.DateType, DateTypeClass),
    (T.TimestampType, TimeTypeClass),
    (
        (T.ByteType, T.ShortType, T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType),
        NumberTypeClass,
    ),
]


def dataset_urn(platform: str, name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},{ENV})"


def field_type_class(spark_type: T.DataType):
    for spark_types, datahub_class in SPARK_TYPE_MAP:
        if isinstance(spark_type, spark_types):
            return datahub_class()
    return StringTypeClass()


def build_schema_metadata(
    table_name: str,
    spark_schema: T.StructType,
) -> SchemaMetadataClass:
    now = int(time.time() * 1000)
    audit_stamp = AuditStampClass(time=now, actor="urn:li:corpuser:datahub")

    fields = [
        SchemaFieldClass(
            fieldPath=field.name,
            type=SchemaFieldDataTypeClass(type=field_type_class(field.dataType)),
            nativeDataType=field.dataType.simpleString(),
            nullable=field.nullable,
        )
        for field in spark_schema.fields
    ]

    return SchemaMetadataClass(
        schemaName=table_name,
        platform=f"urn:li:dataPlatform:{ICEBERG_PLATFORM}",
        version=0,
        created=audit_stamp,
        lastModified=audit_stamp,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=spark_schema.simpleString()),
        fields=fields,
    )


def emit_dataset(
    emitter: DatahubRestEmitter,
    platform: str,
    name: str,
    description: str,
    upstream_urns: list,
    schema_metadata: SchemaMetadataClass | None,
) -> None:
    urn = dataset_urn(platform, name)

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=DatasetPropertiesClass(name=name, description=description),
        )
    )

    if schema_metadata is not None:
        emitter.emit(
            MetadataChangeProposalWrapper(entityUrn=urn, aspect=schema_metadata)
        )

    if upstream_urns:
        upstreams = [
            UpstreamClass(
                dataset=upstream_urn,
                type=DatasetLineageTypeClass.TRANSFORMED,
            )
            for upstream_urn in upstream_urns
        ]
        emitter.emit(
            MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=UpstreamLineageClass(upstreams=upstreams),
            )
        )

    print(f"[emitted] {platform}:{name} ({len(upstream_urns)} upstream(s))")


def run(spark: SparkSession, emitter: DatahubRestEmitter) -> None:
    for platform, name, description in SOURCE_DATASETS:
        emit_dataset(emitter, platform, name, description, [], None)

    for table_name, (description, upstreams) in ICEBERG_TABLES.items():
        upstream_urns = [
            dataset_urn(platform or ICEBERG_PLATFORM, name)
            for platform, name in upstreams
        ]

        schema_metadata = None
        if spark.catalog.tableExists(table_name):
            schema_metadata = build_schema_metadata(
                table_name, spark.table(table_name).schema
            )
        else:
            print(f"[skip-schema] {table_name}: table does not exist yet")

        emit_dataset(
            emitter,
            ICEBERG_PLATFORM,
            table_name,
            description,
            upstream_urns,
            schema_metadata,
        )

    emitter.flush()
    print(
        f"Emitted {len(SOURCE_DATASETS) + len(ICEBERG_TABLES)} datasets to DataHub."
    )


def main() -> None:
    spark = SparkSession.builder.appName("datahub-lineage").getOrCreate()

    try:
        emitter = DatahubRestEmitter(gms_server=GMS_SERVER)
        try:
            emitter.test_connection()
        except Exception as error:
            print(
                f"[skip] Can't reach DataHub GMS at {GMS_SERVER}: {error}. "
                "DataHub is a bonus component (see /datahub/docker-compose.yml) "
                "-- skipping lineage emission rather than failing the pipeline."
            )
            return

        run(spark, emitter)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
