"""Config-driven medallion ETL for file sources and Spark SQL transformations.

Bronze preserves source content plus run metadata.
Silver applies configured casts, quality rules, and deduplication.
Gold runs configured SQL projections/aggregations.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


DEFAULT_CONFIG = "config/medallion_etl.json"
SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def load_config(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        config = json.load(handle)
    required = ("project", "source", "bronze", "silver", "gold", "metadata")
    missing = [key for key in required if key not in config]
    if missing:
        raise ValueError(f"Missing required configuration keys: {missing}")
    return config


def create_spark(config: dict[str, Any], warehouse_dir: str) -> SparkSession:
    spark_config = config.get("spark", {})
    builder = SparkSession.builder.appName(spark_config.get("app_name", config["project"]))
    master = spark_config.get("master")
    if master:
        builder = builder.master(master)
    builder = builder.config("spark.sql.warehouse.dir", warehouse_dir)
    builder = builder.config("spark.sql.adaptive.enabled", str(spark_config.get("adaptive_enabled", True)).lower())
    builder = builder.config("spark.ui.enabled", str(spark_config.get("ui_enabled", False)).lower())
    for name, value in spark_config.get("config", {}).items():
        builder = builder.config(name, str(value))
    return builder.getOrCreate()


def validate_identifier(name: str, label: str) -> str:
    if not SAFE_IDENTIFIER.match(name):
        raise ValueError(f"Unsafe {label} identifier: {name!r}")
    return name


def read_source(spark: SparkSession, name: str, source: dict[str, Any]) -> DataFrame:
    validate_identifier(name, "source table")
    if "inline_rows" in source:
        rows = source["inline_rows"]
        schema = source.get("schema")
        if not rows:
            raise ValueError(f"Inline source {name!r} contains no rows")
        if schema:
            df = spark.createDataFrame(rows, schema)
        else:
            columns = source.get("columns")
            df = spark.createDataFrame(rows, columns) if columns else spark.createDataFrame(rows)
    else:
        path = source["path"]
        format_name = source.get("format", "csv")
        if format_name not in {"csv", "json", "parquet", "orc"}:
            raise ValueError(f"Unsupported source format: {format_name}")
        reader = spark.read.format(format_name).options(**source.get("options", {}))
        if source.get("infer_schema"):
            reader = reader.option("inferSchema", "true")
        elif format_name == "csv":
            reader = reader.option("inferSchema", "false")
        df = reader.load(path)

    for column, data_type in source.get("cast_columns", {}).items():
        validate_identifier(column, "source column")
        df = df.withColumn(column, F.col(column).cast(data_type))
    return df


def add_bronze_metadata(
    df: DataFrame,
    source_name: str,
    run_id: str,
    ingested_at: str,
) -> DataFrame:
    hash_columns = [
        F.coalesce(F.col(column).cast("string"), F.lit("<null>"))
        for column in df.columns
    ]
    return (
        df.withColumn("_run_id", F.lit(run_id))
        .withColumn("_ingested_at", F.lit(ingested_at))
        .withColumn("_source", F.lit(source_name))
        .withColumn("_source_row_hash", F.sha2(F.concat_ws("||", *hash_columns), 256))
    )


def apply_quality_rule(df: DataFrame, rule: dict[str, Any]) -> tuple[DataFrame, DataFrame]:
    expression = rule.get("expression")
    if not expression:
        return df, df.limit(0)
    valid = df.filter(F.expr(expression))
    rejected = df.filter(~F.expr(expression))
    return valid, rejected


def apply_deduplication(df: DataFrame, config: dict[str, Any] | None) -> tuple[DataFrame, int]:
    if not config:
        return df, 0
    keys = [validate_identifier(key, "deduplication key") for key in config["keys"]]
    order_by = config.get("order_by", [])
    if not order_by:
        raise ValueError("Deduplication order_by must contain at least one column")

    ordering: list[Any] = []
    for item in order_by:
        if isinstance(item, str):
            ordering.append(F.col(item).desc())
        else:
            column = validate_identifier(item["column"], "deduplication column")
            ordering.append(F.col(column).desc() if item.get("descending", True) else F.col(column).asc())

    valid_count = df.count()
    window = Window.partitionBy(*[F.col(key) for key in keys]).orderBy(*ordering)
    result = (
        df.withColumn("_dedup_row_number", F.row_number().over(window))
        .filter(F.col("_dedup_row_number") == 1)
        .drop("_dedup_row_number")
    )
    duplicate_count = max(valid_count - result.count(), 0)
    return result, duplicate_count


def write_dataframe(df: DataFrame, config: dict[str, Any], base_output_dir: str, spark: SparkSession) -> str:
    table_name = validate_identifier(config["table"], "output table")
    format_name = config.get("format", "parquet")
    mode = config.get("mode", "overwrite")
    path = str(Path(base_output_dir) / table_name)

    writer = df.write.mode(mode)
    if config.get("partition_columns"):
        writer = writer.partitionBy(*config["partition_columns"])
    writer.format(format_name).save(path)

    df.write.mode(mode).format(format_name).saveAsTable(table_name)
    return path


def build_metadata(
    spark: SparkSession,
    run_id: str,
    ingested_at: str,
    counts: dict[str, int],
) -> DataFrame:
    rows = [(run_id, ingested_at, name, count, count >= 0) for name, count in counts.items()]
    bronze = counts.get("bronze_row_count", 0)
    silver = counts.get("silver_row_count", 0)
    rejected = counts.get("rejected_row_count", 0)
    duplicate = counts.get("duplicate_row_count", 0)
    rows.append((
        run_id,
        ingested_at,
        "bronze_to_silver_reconciliation",
        bronze,
        bronze == silver + rejected + duplicate,
    ))
    return spark.createDataFrame(
        rows,
        "run_id string, ingested_at string, metric_name string, metric_value long, passed boolean",
    )


def run(config_path: str) -> dict[str, Any]:
    config = load_config(config_path)
    base_output_dir = str(Path(config.get("output", {}).get("base_directory", "medallion_output")).resolve())
    warehouse_dir = str(Path(config.get("output", {}).get("warehouse_directory", str(Path(base_output_dir).parent / "warehouse"))).resolve())
    run_id = str(uuid.uuid4())
    ingested_at = datetime.now(timezone.utc).isoformat()

    os.makedirs(base_output_dir, exist_ok=True)
    os.makedirs(warehouse_dir, exist_ok=True)

    spark = create_spark(config, warehouse_dir)
    counts: dict[str, int] = {}
    bronze_frames: dict[str, DataFrame] = {}
    silver_frames: dict[str, DataFrame] = {}

    try:
        total_bronze = 0
        for source_name, source_config in config["source"].items():
            source_df = read_source(spark, source_name, source_config)
            bronze = add_bronze_metadata(source_df, source_name, run_id, ingested_at)
            bronze_frames[source_name] = bronze
            bronze.createOrReplaceTempView(f"bronze_{source_name}")
            bronze_count = bronze.count()
            total_bronze += bronze_count
            counts[f"bronze_{source_name}_row_count"] = bronze_count

        counts["bronze_row_count"] = total_bronze

        bronze_output = config["bronze"]
        for source_name, bronze in bronze_frames.items():
            output_name = bronze_output.get("tables", {}).get(source_name, f"bronze_{source_name}")
            write_config = {
                "table": output_name,
                "format": bronze_output.get("format", "parquet"),
                "mode": bronze_output.get("mode", "overwrite"),
                "partition_columns": bronze_output.get("partition_columns", []),
            }
            bronze.write.mode(write_config["mode"]).format(write_config["format"])
            if write_config["partition_columns"]:
                bronze.write.mode(write_config["mode"]).partitionBy(*write_config["partition_columns"]).format(write_config["format"]).save(str(Path(base_output_dir) / output_name))
            else:
                bronze.write.mode(write_config["mode"]).format(write_config["format"]).save(str(Path(base_output_dir) / output_name))
            bronze.write.mode(write_config["mode"]).format(write_config["format"]).saveAsTable(output_name)

        total_silver = 0
        total_rejected = 0
        total_duplicate = 0
        for silver_config in config["silver"]["tables"]:
            target_name = validate_identifier(silver_config["table"], "silver table")
            source_name = silver_config["source"]
            bronze = bronze_frames[source_name]

            transformed = bronze
            for target_column, expression in silver_config.get("column_expressions", {}).items():
                validate_identifier(target_column, "column")
                transformed = transformed.withColumn(target_column, F.expr(expression))

            if silver_config.get("select_columns"):
                columns = [F.expr(expression).alias(target) for target, expression in silver_config["select_columns"].items()]
                transformed = transformed.select(*columns)

            valid, rejected = apply_quality_rule(transformed, silver_config.get("quality", {}))
            valid, duplicate_count = apply_deduplication(valid, silver_config.get("deduplicate"))

            valid = valid.withColumn("_validated_at", F.current_timestamp())
            silver_frames[target_name] = valid
            valid.createOrReplaceTempView(target_name)
            rejected.createOrReplaceTempView(f"rejected_{target_name}")

            silver_count = valid.count()
            rejected_count = rejected.count()
            total_silver += silver_count
            total_rejected += rejected_count
            total_duplicate += duplicate_count
            counts[f"silver_{target_name}_row_count"] = silver_count
            counts[f"rejected_{target_name}_row_count"] = rejected_count

            write_config = {**silver_config, "format": silver_config.get("format", "parquet")}
            path = str(Path(base_output_dir) / target_name)
            valid.write.mode(silver_config.get("mode", "overwrite")).format(write_config["format"]).save(path)
            valid.write.mode(silver_config.get("mode", "overwrite")).format(write_config["format"]).saveAsTable(target_name)

            rejected_path = str(Path(base_output_dir) / f"rejected_{target_name}")
            rejected.write.mode(silver_config.get("mode", "overwrite")).format(write_config["format"]).save(rejected_path)
            rejected.write.mode(silver_config.get("mode", "overwrite")).format(write_config["format"]).saveAsTable(f"rejected_{target_name}")

        counts["silver_row_count"] = total_silver
        counts["rejected_row_count"] = total_rejected
        counts["duplicate_row_count"] = total_duplicate

        gold_frames: dict[str, DataFrame] = {}
        for gold_config in config["gold"]["tables"]:
            target_name = validate_identifier(gold_config["table"], "gold table")
            sql_text = gold_config.get("sql")
            if not sql_text:
                raise ValueError(f"Gold table {target_name!r} requires a SQL expression")
            gold = spark.sql(sql_text).withColumn("_gold_updated_at", F.current_timestamp())
            gold_frames[target_name] = gold
            gold.createOrReplaceTempView(target_name)
            counts[f"gold_{target_name}_row_count"] = gold.count()

            path = str(Path(base_output_dir) / target_name)
            gold.write.mode(gold_config.get("mode", "overwrite")).format(gold_config.get("format", "parquet")).save(path)
            gold.write.mode(gold_config.get("mode", "overwrite")).format(gold_config.get("format", "parquet")).saveAsTable(target_name)

        metadata = build_metadata(spark, run_id, ingested_at, counts)
        metadata_config = config["metadata"]
        metadata_table = validate_identifier(metadata_config["table"], "metadata table")
        metadata.createOrReplaceTempView(metadata_table)
        counts["metadata_row_count"] = metadata.count()
        metadata_path = str(Path(base_output_dir) / metadata_table)
        metadata.write.mode(metadata_config.get("mode", "overwrite")).format(metadata_config.get("format", "parquet")).save(metadata_path)
        metadata.write.mode(metadata_config.get("mode", "overwrite")).format(metadata_config.get("format", "parquet")).saveAsTable(metadata_table)

        print("\nMedallion ETL metadata")
        metadata.orderBy("metric_name").show(truncate=False)
        for gold_name, gold in gold_frames.items():
            print(f"\nGold table: {gold_name}")
            gold.show(truncate=False)

        return {
            "run_id": run_id,
            "bronze_tables": list(bronze_frames),
            "silver_tables": list(silver_frames),
            "gold_tables": list(gold_frames),
            "metadata_table": metadata_table,
            "counts": counts,
        }
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run a config-driven medallion PySpark ETL")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    print(json.dumps(run(args.config), indent=2, default=str))
