# PySpark Medallion ETL

This project includes a local end-to-end PySpark ETL that demonstrates a medallion architecture:

- **Bronze**: immutable raw input with ingestion, run, source, and row-hash metadata.
- **Silver**: typed and normalized records, data-quality filtering, quarantine records, and deterministic deduplication.
- **Gold**: paid-order regional aggregates ready for analytics.

The pipeline also writes reconciliation and quality metrics to `etl_metadata` and publishes final outputs as Spark tables:

- `gold_order_summary` — final analytics table
- `etl_metadata` — run-level observability metrics
- `rejected_orders` — quarantined Silver candidates

## Run

Use Java 17 with this PySpark environment:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
python medallion_etl.py --output-dir medallion_output
```

## Outputs

Under `medallion_output/`:

- `bronze_orders/`
- `silver_orders/`
- `rejected_orders/`
- `gold_order_summary/`
- `etl_metadata/`

Each run adds a unique `_run_id` and ingestion timestamp. Parquet is used for durable layer storage; Spark catalog tables provide the final query interface.

## Data-quality checks

- Required keys and dimensions are present.
- Amount is non-null and non-negative.
- Status is `PAID` or `CANCELLED`.
- Order date is valid.
- Duplicate `order_id` records are resolved by latest order date and deterministic tie-breakers.
- Bronze row reconciliation confirms accepted, rejected, and duplicate record accounting.
