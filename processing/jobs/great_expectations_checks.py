"""Bonus data quality layer: Great Expectations suites over the Gold tables.

This complements `data_quality_checks.py` (the required, hand-written SQL
reconciliation/PK/FK checks that gate the pipeline) with expectation-based
validation using the Great Expectations library, per the assignment's bonus
component. Every Gold table is small (dimensions, facts, and a per-store
aggregate over a 20k-row dataset), so each one is validated as an in-memory
Spark DataFrame through GX's Spark execution engine -- no external GX project,
Data Docs site, or metadata store is set up; an ephemeral, in-memory
DataContext is enough for a one-shot batch job like this.

Pinned to the 0.18.x line: its Fluent "Validator" API
(`context.sources.add_spark(...)` -> `context.get_validator(...)` ->
`validator.expect_...(...)`) is the simplest, most stable way to validate a
Spark DataFrame with GX for a single batch run like this one. GX 1.x replaces
this with a more ceremonious Batch/Validation-Definition API aimed at
long-lived pipelines, which buys nothing here.
"""

from __future__ import annotations

from great_expectations.data_context import EphemeralDataContext
from great_expectations.data_context.types.base import (
    DataContextConfig,
    InMemoryStoreBackendDefaults,
)
from pyspark.sql import DataFrame, SparkSession


REQUIRED_TABLES = [
    "lake.gold.dim_date",
    "lake.gold.dim_road_segment",
    "lake.gold.dim_store",
    "lake.gold.fact_orders",
    "lake.gold.fact_customer_reviews",
    "lake.gold.fact_traffic_observations",
    "lake.gold.agg_store_performance",
]

# table_name -> list of (expectation_method_name, kwargs)
EXPECTATION_SUITES = {
    "lake.gold.dim_date": [
        ("expect_column_values_to_not_be_null", {"column": "date_key"}),
        ("expect_column_values_to_be_unique", {"column": "date_key"}),
        ("expect_column_values_to_not_be_null", {"column": "calendar_date"}),
        (
            "expect_column_values_to_be_between",
            {"column": "month", "min_value": 1, "max_value": 12},
        ),
        (
            "expect_column_values_to_be_between",
            {"column": "day_of_week", "min_value": 1, "max_value": 7},
        ),
        (
            "expect_column_values_to_be_in_set",
            {"column": "is_weekend", "value_set": [True, False]},
        ),
    ],
    "lake.gold.dim_road_segment": [
        ("expect_column_values_to_not_be_null", {"column": "road_segment_key"}),
        ("expect_column_values_to_be_unique", {"column": "road_segment_key"}),
        ("expect_column_values_to_not_be_null", {"column": "road_segment_id"}),
        ("expect_column_values_to_be_unique", {"column": "road_segment_id"}),
        ("expect_column_values_to_not_be_null", {"column": "latitude"}),
        ("expect_column_values_to_not_be_null", {"column": "longitude"}),
    ],
    "lake.gold.dim_store": [
        ("expect_column_values_to_not_be_null", {"column": "store_key"}),
        ("expect_column_values_to_be_unique", {"column": "store_key"}),
        ("expect_column_values_to_not_be_null", {"column": "store_id"}),
        ("expect_column_values_to_not_be_null", {"column": "store_name"}),
        ("expect_column_values_to_not_be_null", {"column": "valid_from"}),
        ("expect_column_values_to_not_be_null", {"column": "valid_to"}),
        (
            "expect_column_values_to_be_in_set",
            {"column": "is_current", "value_set": [True, False]},
        ),
        (
            "expect_column_pair_values_a_to_be_greater_than_b",
            {"column_A": "valid_to", "column_B": "valid_from"},
        ),
    ],
    "lake.gold.fact_orders": [
        ("expect_column_values_to_not_be_null", {"column": "order_key"}),
        ("expect_column_values_to_be_unique", {"column": "order_key"}),
        ("expect_column_values_to_not_be_null", {"column": "store_key"}),
        ("expect_column_values_to_not_be_null", {"column": "date_key"}),
        (
            "expect_column_values_to_be_between",
            {"column": "order_value", "min_value": 0.01, "max_value": None},
        ),
        (
            "expect_column_values_to_be_between",
            {"column": "customer_rating", "min_value": 1, "max_value": 5},
        ),
    ],
    "lake.gold.fact_customer_reviews": [
        ("expect_column_values_to_not_be_null", {"column": "review_key"}),
        ("expect_column_values_to_be_unique", {"column": "review_key"}),
        ("expect_column_values_to_not_be_null", {"column": "store_key"}),
        ("expect_column_values_to_not_be_null", {"column": "date_key"}),
        (
            "expect_column_values_to_be_between",
            {"column": "rating", "min_value": 1, "max_value": 5},
        ),
    ],
    "lake.gold.fact_traffic_observations": [
        (
            "expect_column_values_to_not_be_null",
            {"column": "traffic_observation_key"},
        ),
        (
            "expect_column_values_to_be_unique",
            {"column": "traffic_observation_key"},
        ),
        ("expect_column_values_to_not_be_null", {"column": "store_key"}),
        ("expect_column_values_to_not_be_null", {"column": "date_key"}),
        (
            "expect_column_values_to_be_between",
            {"column": "vehicle_count", "min_value": 0, "max_value": None},
        ),
        (
            "expect_column_values_to_be_between",
            {"column": "average_speed", "min_value": 0, "max_value": None},
        ),
        (
            "expect_column_values_to_be_between",
            {"column": "lane_occupancy_rate", "min_value": 0, "max_value": None},
        ),
        (
            "expect_column_values_to_be_between",
            {"column": "jam_density_index", "min_value": 0, "max_value": None},
        ),
    ],
    "lake.gold.agg_store_performance": [
        ("expect_column_values_to_not_be_null", {"column": "store_id"}),
        ("expect_column_values_to_be_unique", {"column": "store_id"}),
        (
            "expect_column_values_to_be_between",
            {
                "column": "delayed_order_rate",
                "min_value": 0,
                "max_value": 1,
            },
        ),
        (
            "expect_column_values_to_be_between",
            {
                "column": "negative_review_rate",
                "min_value": 0,
                "max_value": 1,
            },
        ),
        (
            "expect_column_values_to_be_between",
            {
                "column": "traffic_anomaly_rate",
                "min_value": 0,
                "max_value": 1,
            },
        ),
    ],
}


def validate_required_tables(spark: SparkSession) -> None:
    missing_tables = [
        table_name
        for table_name in REQUIRED_TABLES
        if not spark.catalog.tableExists(table_name)
    ]

    if missing_tables:
        raise ValueError(
            "Missing required tables: " + ", ".join(missing_tables)
        )


def build_context() -> EphemeralDataContext:
    return EphemeralDataContext(
        project_config=DataContextConfig(
            store_backend_defaults=InMemoryStoreBackendDefaults()
        )
    )


def validate_table(
    context: EphemeralDataContext,
    datasource,
    table_name: str,
    dataframe: DataFrame,
    expectations: list,
) -> bool:
    asset_name = table_name.replace(".", "_")
    suite_name = f"{asset_name}_suite"

    data_asset = datasource.add_dataframe_asset(name=asset_name)
    batch_request = data_asset.build_batch_request(dataframe=dataframe)

    context.add_or_update_expectation_suite(suite_name)

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name,
    )

    for method_name, kwargs in expectations:
        getattr(validator, method_name)(**kwargs)

    result = validator.validate()
    success = bool(result["success"])

    if success:
        print(f"[PASS] {table_name} ({len(expectations)} expectations)")
    else:
        print(f"[FAIL] {table_name}:")
        for expectation_result in result["results"]:
            if not expectation_result["success"]:
                config = expectation_result["expectation_config"]
                column = config["kwargs"].get("column", "<table>")
                print(f"    - {config['expectation_type']} on {column}")

    return success


def run_checks(spark: SparkSession) -> None:
    context = build_context()
    datasource = context.sources.add_spark(name="gold_layer")

    failures = []

    for table_name, expectations in EXPECTATION_SUITES.items():
        dataframe = spark.table(table_name)

        success = validate_table(
            context,
            datasource,
            table_name,
            dataframe,
            expectations,
        )

        if not success:
            failures.append(table_name)

    if failures:
        raise ValueError(
            "Great Expectations checks failed for: " + ", ".join(failures)
        )

    print(
        f"All {len(EXPECTATION_SUITES)} Great Expectations suites passed."
    )


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("great-expectations-checks")
        .getOrCreate()
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        validate_required_tables(spark)
        run_checks(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
