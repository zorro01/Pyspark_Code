# PySpark Execution Flow and Backend Memory

## Purpose

Use this handout to understand what a PySpark DataFrame program asks Spark to do, when work actually runs, and how to explain the execution in a data engineering interview. The code snippets build on one another; this is a reading document, not a script that must be run top to bottom.

The example uses a tiny order dataset so the results are easy to check. Real jobs usually read data from distributed storage such as Parquet files or a table, rather than creating a large Python list on the driver.

## Execution at a Glance

```text
PySpark code on the driver
  -> DataFrame logical plan
  -> action requests a result
  -> Spark optimizes and creates a physical plan
  -> job execution DAG is divided into stages at shuffle boundaries
  -> tasks process partitions on executors
  -> results are written to storage or returned to the driver
```

In `local[*]` mode, the driver and task execution share one machine and JVM process, using local worker threads. In a cluster, executors run in separate processes and have their own resource limits.

## Example Data

The source contains five orders. One is cancelled and should not count toward paid revenue.

| order_id | region | amount | status |
| ---: | --- | ---: | --- |
| 1 | North | 120.0 | PAID |
| 2 | South | 80.0 | PAID |
| 3 | North | 50.0 | CANCELLED |
| 4 | North | 30.0 | PAID |
| 5 | South | 40.0 | PAID |

## Step 1: Start Spark

**Description:** Create the Spark application. `SparkSession` is the main entry point for DataFrame and SQL operations.

**PySpark Code:**
```python
import os
import sys

from pyspark.sql import SparkSession

# Keep Python worker processes on the same interpreter as this driver.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .appName("execution-flow-tutorial")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)
```

**Input:** The Python process, a compatible Java runtime, PySpark, and the machine's available CPU cores.

**Output:** A `SparkSession` named `execution-flow-tutorial`. The Spark UI URL is available at `spark.sparkContext.uiWebUrl` while the application is active.

**Backend Memory Steps:** The driver creates a Spark context and communicates with Spark's JVM through Py4J. In local mode, task work runs in local threads rather than separate executor containers. `spark.sql.shuffle.partitions` sets the initial partition count for many SQL shuffle operations; Adaptive Query Execution (AQE) may change the plan or partitioning at runtime.

## Step 2: Create the Source DataFrame

**Description:** Define five sample orders and an explicit schema so each column has a known type.

**PySpark Code:**
```python
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

rows = [
    (1, "North", 120.0, "PAID"),
    (2, "South", 80.0, "PAID"),
    (3, "North", 50.0, "CANCELLED"),
    (4, "North", 30.0, "PAID"),
    (5, "South", 40.0, "PAID"),
]

schema = StructType([
    StructField("order_id", IntegerType(), nullable=False),
    StructField("region", StringType(), nullable=False),
    StructField("amount", DoubleType(), nullable=False),
    StructField("status", StringType(), nullable=False),
])

orders = spark.createDataFrame(rows, schema)
orders.show(truncate=False)
```

**Input:** Five Python tuples held by the driver process.

**Output:** An `orders` DataFrame with `order_id`, `region`, `amount`, and `status` columns, matching the example table above.

**Backend Memory Steps:** The explicit schema avoids type inference. When data is created from a local Python collection, that collection starts in driver memory and must pass through Spark's local data-creation path. For large datasets, read from distributed storage so the driver does not need to hold all input records in a Python list. `show()` is an action: it asks Spark to compute and return a bounded number of rows for display.

## Step 3: Build Lazy Transformations

**Description:** Filter out cancelled orders and keep only the columns needed for the analysis.

**PySpark Code:**
```python
from pyspark.sql import functions as F

paid_orders = (
    orders
    .filter(F.col("status") == "PAID")
    .select("order_id", "region", "amount")
)
```

**Input:** The five-row `orders` DataFrame.

**Output:** A new DataFrame definition for four paid orders. No rows are displayed or returned to Python by these two transformation calls alone.

**Backend Memory Steps:** DataFrame transformations are lazy. Spark records the filter and projection in a logical plan; it does not normally execute the whole distributed computation at each method call. Filter and select are narrow transformations: each output partition can be computed from its corresponding input partition without redistributing rows across the cluster.

## Step 4: Inspect the Plan

**Description:** Ask Spark to display the planned operations before requesting the result rows.

**PySpark Code:**
```python
paid_orders.explain(mode="formatted")
```

**Input:** The logical plan for filtering and selecting from `orders`.

**Output:** A textual plan with operators such as a source scan, filter, and project. `explain()` does not display the DataFrame's result rows.

**Backend Memory Steps:** Spark resolves column names and types, then Catalyst applies applicable optimizations, such as removing unused columns and simplifying expressions. Spark creates a physical plan describing how it can execute the query. Calling `explain()` requests the plan but is not a distributed action like `count()` or `show()`. With AQE enabled, some physical-plan decisions can be revised after runtime statistics become available.

## Step 5: Aggregate and Trigger a Job

**Description:** Calculate paid revenue and order count for each region, then display the result.

**PySpark Code:**
```python
regional_totals = (
    paid_orders
    .groupBy("region")
    .agg(
        F.round(F.sum("amount"), 2).alias("paid_revenue"),
        F.count("*").alias("order_count"),
    )
    .orderBy("region")
)

regional_totals.show(truncate=False)
```

**Input:** North has paid amounts 120.0 and 30.0. South has paid amounts 80.0 and 40.0.

**Output:**

| region | paid_revenue | order_count |
| --- | ---: | ---: |
| North | 150.0 | 2 |
| South | 120.0 | 2 |

**Backend Memory Steps:** `groupBy` is a wide transformation because rows with the same grouping key must be brought together. Spark can partially aggregate records in input partitions, then exchange data by `region`; this exchange is a shuffle and typically creates a stage boundary. `orderBy` requests a global ordering and can add distributed sorting and another shuffle. When `show()` requests the result, Spark schedules the execution DAG: the DAGScheduler divides work into stages at shuffle boundaries, then tasks process partitions. Shuffle processing uses memory and may spill intermediate data to local disk under memory pressure. The exact task and stage counts can vary with input partitions and AQE.

## Step 6: Cache Reused Data

**Description:** Mark `paid_orders` for caching, then count it to make Spark compute and store its partitions.

**PySpark Code:**
```python
paid_orders.cache()
paid_order_count = paid_orders.count()
print(paid_order_count)
```

**Input:** The lazy plan describing four paid orders.

**Output:** `4`. The computed partitions are now available from the cache for later operations that reuse the same DataFrame plan.

**Backend Memory Steps:** `cache()` marks the DataFrame for persistence but does not immediately load its rows. `count()` is an action, so Spark runs the plan and stores the computed partitions. DataFrame caching uses a memory-and-disk storage level by default in current Spark versions. Cached blocks consume executor storage resources; execution for joins, sorts, or aggregations also needs memory. If memory is scarce, blocks can be evicted or data can spill to disk, so cache only data that is reused enough to justify its cost.

## Step 7: Reuse the Cache and Broadcast a Lookup

**Description:** Compare each region's paid revenue with a small target table.

**PySpark Code:**
```python
targets = spark.createDataFrame(
    [("North", 140.0), ("South", 100.0)],
    ["region", "revenue_target"],
)

target_comparison = (
    regional_totals
    .join(F.broadcast(targets), on="region", how="inner")
    .withColumn(
        "above_target",
        F.col("paid_revenue") > F.col("revenue_target"),
    )
)

target_comparison.show(truncate=False)
```

**Input:** Regional totals derived from the four paid orders and two regional revenue targets.

**Output:** North has revenue 150.0 against a target of 140.0; South has revenue 120.0 against a target of 100.0. Both are above target.

**Backend Memory Steps:** The aggregation still requires grouping work, and the global sort may require a shuffle. Because `paid_orders` was cached and materialized, Spark can reuse those cached blocks rather than recomputing the source lineage. `broadcast()` marks the small target relation for distribution to the workers, allowing a broadcast hash join that usually avoids shuffling the larger side. Broadcasting a relation that is too large can consume excessive executor memory. In local mode these operations share a JVM; on a cluster, executors have separate processes and memory limits.

## Step 8: Release Resources

**Description:** Remove the cached data when it is no longer needed, then stop the Spark application.

**PySpark Code:**
```python
paid_orders.unpersist()
spark.stop()
```

**Input:** An active Spark application and cached paid-order partitions.

**Output:** Cached blocks are eligible for release, and the Spark context shuts down.

**Backend Memory Steps:** `unpersist()` asks Spark to remove the cached blocks. `spark.stop()` shuts down the Spark context and local worker threads. Avoid calling `collect()` or `toPandas()` on unbounded data: those operations transfer the selected result to driver memory and can cause a driver out-of-memory failure. A bounded `show()` is intended for inspection, not for moving a full production dataset into Python.

## PySpark Function Readout

| Function | Input | Output | Backend Step in Memory |
| --- | --- | --- | --- |
| `SparkSession.builder.getOrCreate()` | Application name, master, and Spark configuration | Active `SparkSession` | Starts or reuses the driver-side Spark context and JVM connection. In local mode, task execution uses local threads. |
| `spark.createDataFrame(rows, schema)` | Python rows and a schema | DataFrame | Constructs a DataFrame plan from the supplied data. A local Python collection originates in driver memory; large inputs should be read from distributed storage. |
| `DataFrame.filter(condition)` | DataFrame and a Boolean expression | Filtered DataFrame plan | Adds a lazy filter expression. During execution, Spark evaluates it against rows in each partition; no full result is returned to the driver. |
| `DataFrame.select(columns)` | DataFrame and requested columns or expressions | Projected DataFrame plan | Adds a lazy projection. Catalyst can prune unused columns and pipeline this narrow operation with nearby work. |
| `DataFrame.explain()` | DataFrame plan | Logical/physical plan text | Analyzes and displays the plan; it does not normally execute the row computation or materialize the result. |
| `DataFrame.groupBy(keys)` | DataFrame and grouping keys | Grouped-data object | Defines grouping for a later aggregation. Grouping commonly requires redistributing rows by key, creating a shuffle. |
| `GroupedData.agg(...)` | Grouped data and aggregate expressions | Aggregated DataFrame plan | Builds partial and final aggregation work. The final grouping commonly reads shuffle data; intermediate state uses execution memory and may spill. |
| `F.sum`, `F.count`, `F.round` | Column expressions | Spark SQL expressions | Build native expressions in the query plan; they are not Python loops over collected rows. Aggregates are computed as part of Spark tasks. |
| `DataFrame.orderBy(columns)` | DataFrame and sort keys | Sorted DataFrame plan | Requests a distributed ordering. A global sort can require an exchange/shuffle and sorting memory, with possible disk spill. |
| `DataFrame.show()` | DataFrame and display limit | Printed sample rows | Triggers a job, then returns only a bounded sample to the driver for display. The plan's required upstream work still runs. |
| `DataFrame.cache()` | DataFrame | Same DataFrame, marked for persistence | Records a persistence request but does not load rows yet. The first action computes partitions and stores cached blocks using the configured storage level. |
| `DataFrame.count()` | DataFrame | One integer returned to the driver | Triggers distributed work and aggregates a count. It returns a scalar, not all DataFrame rows. |
| `F.broadcast(df)` | Small lookup DataFrame | DataFrame with a broadcast-join hint | Signals Spark to distribute the small relation to executors. This can avoid shuffling the larger join side, but the broadcast consumes executor memory. |
| `DataFrame.join(other, key, how)` | Two DataFrames, join keys, and join type | Joined DataFrame plan | Adds a lazy join. Spark chooses a physical strategy; absent a broadcast strategy, it may shuffle one or both sides. |
| `DataFrame.withColumn(name, expression)` | DataFrame, output column name, and expression | DataFrame with the new or replaced column | Adds a lazy expression to the plan. Built-in expressions can be optimized and evaluated in Spark tasks. |
| `DataFrame.unpersist()` | Cached DataFrame | Same DataFrame handle | Requests removal of cached blocks from executor storage so those resources can be reused. |
| `spark.stop()` | Active Spark session/context | Stopped Spark application | Shuts down the Spark context, local worker threads, and application resources. |
| `DataFrame.collect()` | DataFrame | All result rows as a Python list | Triggers execution and transfers every result row to driver memory; unsafe for unbounded or large datasets. |

## Interview Preparation

### A Strong Short Answer

“DataFrame transformations such as `filter`, `select`, and `groupBy` build a lazy query plan. An action such as `count`, `show`, or `write` requests a result, so Spark optimizes the plan and schedules a job. The job is divided into stages at shuffle boundaries, and tasks process partitions on executors. Narrow transformations can usually pipeline within a stage; wide transformations such as grouping and many joins redistribute data and incur shuffle cost. I check the physical plan and Spark UI to verify what happened.”

### Common Questions

**What is the difference between a transformation and an action?**

A transformation describes a new DataFrame, usually without computing its rows immediately. An action requests a result or side effect and triggers execution. Examples of actions include `count()`, `show()`, `collect()`, and writing a DataFrame.

**What is the difference between a job, a stage, and a task?**

A job is work submitted by an action. A stage is a group of operations Spark can run together without crossing a shuffle dependency. A task is the unit of work for one partition within a stage. One job can contain multiple stages, and a stage usually has one task per input partition it processes.

**Why is a shuffle expensive?**

Rows must be repartitioned between workers by key or ordering. This can require serialization, network transfer, disk I/O, sorting, and additional memory. A shuffle is also a common stage boundary, so downstream work waits for the required shuffle data.

**When should data be cached?**

Cache a DataFrame when it is expensive to recompute and reused by multiple actions. The first action after `cache()` materializes it. Caching consumes storage resources and may evict other blocks or compete with execution memory; call `unpersist()` when finished.

**What is the difference between driver and executor memory pressure?**

The driver coordinates the application and receives results requested by the client. `collect()` and `toPandas()` can overload driver memory. Executors process partitions, shuffle data, and store cached blocks; skew, oversized partitions, large joins, or excessive caching can pressure executor memory.

**What should you inspect in the Spark UI?**

Start with the SQL physical plan and Jobs/Stages tabs. Compare task durations, shuffle read/write, spill, input size, and garbage collection. A few unusually slow tasks can indicate skew or oversized partitions. Use the Executors tab to inspect active work and memory behavior. A plan predicts execution; runtime metrics confirm what actually happened.

### Terms to Remember

| Term | Interview-ready meaning |
| --- | --- |
| Driver | Coordinates the Spark application, builds plans, and schedules work. |
| Executor | Runs tasks and may cache data and process shuffle blocks. |
| Partition | A unit of distributed data and the usual unit of task parallelism. |
| Lazy evaluation | Spark records transformations and delays execution until needed. |
| DAG | A dependency graph describing work and the order it must run. |
| Narrow transformation | An operation that can compute output partitions from corresponding input partitions without a data redistribution. |
| Wide transformation | An operation that needs data from multiple input partitions, commonly requiring a shuffle. |
| AQE | Runtime optimization that can revise aspects of a query using observed statistics. |
| Lineage | The recorded dependencies Spark can use to recompute lost partitions. |

## Practical Reminders

- Read the physical plan with `explain()`; do not guess whether a join is broadcast or shuffled.
- Treat task and stage counts as runtime details. Input partitioning and AQE can change them.
- Prefer built-in Spark SQL functions so Catalyst can optimize expressions.
- Watch for skew: one hot key can create a long tail of slow tasks even when most tasks finish quickly.
- Keep driver results bounded, release caches, and validate output correctness after performance changes.
- Match the Python worker interpreter to the driver and use a Java version supported by the installed Spark distribution.