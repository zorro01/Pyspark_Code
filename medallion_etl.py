"""Medallion-style PySpark ETL with data-quality metadata and a final Gold table."""

import argparse
import json
import uuid
from datetime import datetime, timezone
from pathlib import PurePath

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window


RAW_SCHEMA = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("region", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("status", StringType(), True),
    StructField("order_date", StringType(), True),
])


def create_spark(app_name: str, warehouse_dir: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def raw_rows() -> list:
    return [
        (1, "North", "120.0", "PAID", "2026-12-01"),
        (2, "South", "80.0", "PAID", "2026-12-02"),
        (3, "North", "50.0", "CANCELLED", "2026-12-03"),
        (4, "North", "30.0", "PAID", "2026-12-04"),
        (5, "South", "40.0", "PAID", "2026-12-05"),
        (5, "South", "45.0", "PAID", "2026-12-06"),
        (6, "West", "-10.0", "PAID", "2026-12-06"),
        (7, "East", None, "PAID", "2026-12-07"),
        (None, "East", "25.0", "PAID", "2026-12-07"),
    ]


def write_parquet(df: DataFrame, path: str, mode: str = "overwrite") -> None:
    df.write.mode(mode).parquet(path)


def bronze_transform(spark: SparkSession, run_id: str, ingested_at: str) -> DataFrame:
    bronze = spark.createDataFrame(raw_rows(), RAW_SCHEMA)
    bronze = bronze.withColumn("amount", F.col("amount").cast(DoubleType()))
    bronze = bronze.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    bronze = bronze.withColumn("status", F.upper(F.trim("status")))
    bronze = bronze.withColumn("_run_id", F.lit(run_id))
    bronze = bronze.withColumn("_ingested_at", F.lit(ingested_at))
    bronze = bronze.withColumn("_source", F.lit("sample_orders"))
    bronze = bronze.withColumn("_source_row_hash", F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in RAW_SCHEMA.fieldNames()]),
        256,
    ))
    return bronze


def silver_transform(bronze: DataFrame) -> tuple[DataFrame, DataFrame, int]:
    rule = (
        F.col("order_id").isNotNull()
        & F.col("region").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") >= 0)
        & F.col("status").isNotNull()
        & F.col("order_date").isNotNull()
        & F.col("status").isin("PAID", "CANCELLED")
    )

    valid = bronze.filter(rule)
    rejected = bronze.filter(~rule)

    window = Window.partitionBy("order_id").orderBy(
        F.col("order_date").desc(),
        F.col("_ingested_at").desc(),
        F.col("_source_row_hash").desc(),
    )
    silver = (
        valid.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
        .withColumn("_validated_at", F.current_timestamp())
    )
    duplicate_count = valid.count() - silver.count()
    return silver, rejected, duplicate_count


def gold_transform(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("status") == "PAID")
        .groupBy("region")
        .agg(
            F.countDistinct("order_id").alias("paid_order_count"),
            F.round(F.sum("amount"), 2).alias("paid_revenue"),
            F.max("order_date").alias("latest_order_date"),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def quality_metadata(
    run_id: str,
    ingested_at: str,
    bronze: DataFrame,
    silver: DataFrame,
    rejected: DataFrame,
    gold: DataFrame,
    duplicate_count: int,
) -> DataFrame:
    bronze_count = bronze.count()
    silver_count = silver.count()
    rejected_count = rejected.count()
    gold_count = gold.count()

    return bronze.sparkSession.createDataFrame([
        (
            run_id,
            ingested_at,
            "bronze_row_count",
            bronze_count,
            bronze_count >= 0,
        ),
        (
            run_id,
            ingested_at,
            "silver_row_count",
            silver_count,
            silver_count >= 0,
        ),
        (
            run_id,
            ingested_at,
            "rejected_row_count",
            rejected_count,
            rejected_count >= 0,
        ),
        (
            run_id,
            ingested_at,
            "gold_row_count",
            gold_count,
            gold_count >= 0,
        ),
        (
            run_id,
            ingested_at,
            "bronze_to_silver_reconciliation",
            bronze_count,
            bronze_count == silver_count + rejected_count + duplicate_count,
        ),
    ], "run_id string, ingested_at string, metric_name string, metric_value long, passed boolean")


def run(output_dir: str) -> dict:
    run_id = str(uuid.uuid4())
    ingested_at = datetime.now(timezone.utc).isoformat()
    output_path = PurePath(output_dir)
    warehouse_dir = str(output_path.parent / "warehouse")

    spark = create_spark("MedallionPySparkETL", warehouse_dir)
    try:
        bronze = bronze_transform(spark, run_id, ingested_at)
        silver, rejected, duplicate_count = silver_transform(bronze)
        gold = gold_transform(silver)
        metadata = quality_metadata(
            run_id, ingested_at, bronze, silver, rejected, gold, duplicate_count
        )

        bronze_path = str(output_path / "bronze_orders")
        silver_path = str(output_path / "silver_orders")
        rejected_path = str(output_path / "rejected_orders")
        gold_path = str(output_path / "gold_order_summary")
        metadata_path = str(output_path / "etl_metadata")

        write_parquet(bronze, bronze_path)
        write_parquet(silver, silver_path)
        write_parquet(rejected, rejected_path)
        write_parquet(gold, gold_path)
        write_parquet(metadata, metadata_path)

        gold.write.mode("overwrite").saveAsTable("gold_order_summary")
        metadata.write.mode("overwrite").saveAsTable("etl_metadata")
        rejected.write.mode("overwrite").saveAsTable("rejected_orders")

        print("\nMedallion ETL run metadata")
        metadata.orderBy("metric_name").show(truncate=False)
        print("\nFinal Gold table")
        spark.table("gold_order_summary").orderBy("region").show(truncate=False)

        return {
            "run_id": run_id,
            "bronze_path": bronze_path,
            "silver_path": silver_path,
            "rejected_path": rejected_path,
            "gold_path": gold_path,
            "metadata_path": metadata_path,
            "gold_table": "gold_order_summary",
            "metadata_table": "etl_metadata",
        }
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run a medallion PySpark ETL")
    parser.add_argument("--config", default="config/medallion_etl.json")
    parser.add_argument("--output-dir", help="Deprecated compatibility option")
    args = parser.parse_args()

    temporary_config = None
    if args.output_dir:
        with open(args.config, "r", encoding="utf-8") as handle:
            compatibility_config = json.load(handle)
        compatibility_config.setdefault("output", {})["base_directory"] = args.output_dir
        temporary_config = ".medallion_etl.compatibility.json"
        with open(temporary_config, "w", encoding="utf-8") as handle:
            json.dump(compatibility_config, handle)
        args.config = temporary_config

    from config_driven_medallion_etl import run as run_config_driven

    try:
        print(json.dumps(run_config_driven(args.config), indent=2, default=str))
    finally:
        if temporary_config:
            from pathlib import Path

            Path(temporary_config).unlink(missing_ok=True)
