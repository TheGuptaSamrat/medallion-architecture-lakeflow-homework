# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: build monthly stock summary and daily crossover signals
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook reads **only** from
# MAGIC `<prefix>_silver` (never quarantine) and deterministically rebuilds:
# MAGIC - `<prefix>_gold_monthly`: monthly rollup per source, ticker, interval, and month.
# MAGIC - `<prefix>_gold_crossovers`: daily golden cross and death cross events based on 50-session
# MAGIC   and 200-session simple moving averages of `close`.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_hw1",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
import re

from pyspark.sql import functions as F, Window

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver = table("silver")
gold_monthly = table("gold_monthly")
gold_crossovers = table("gold_crossovers")

if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Monthly rollup (`<prefix>_gold_monthly`)
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {gold_monthly} USING DELTA AS
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    min(bar_date) AS first_session, max(bar_date) AS last_session,
    count(*) AS observed_sessions,
    min_by(open, bar_date) AS first_open,
    max(high) AS period_high,
    min(low) AS period_low,
    min_by(close, bar_date) AS first_close,
    max_by(close, bar_date) AS last_close,
    sum(volume) AS total_volume
  FROM {silver}
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT *,
  CASE WHEN observed_sessions > 1
    THEN 100.0 * (last_close / first_close - 1.0)
  END AS close_change_pct
FROM monthly
""")

summary = spark.table(gold_monthly)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold monthly table ({gold_monthly}): {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Daily SMA crossover signals (`<prefix>_gold_crossovers`)
# MAGIC - Partition by `(source, symbol, bar_interval)` and order by `bar_date`.
# MAGIC - Compute `sma_50` and `sma_200` over the last 50 and 200 **observed sessions** (including
# MAGIC   the current row). Partial windows return `NULL`.
# MAGIC - The 200th session is the first with a full `sma_200`; the 201st session is the first that
# MAGIC   can emit a signal.
# MAGIC - Emit `golden_cross` when `prev_sma_50 <= prev_sma_200` and `sma_50 > sma_200`.
# MAGIC - Emit `death_cross` when `prev_sma_50 >= prev_sma_200` and `sma_50 < sma_200`.
# MAGIC - Equality on the current session does not signal, and staying strictly on the same side
# MAGIC   does not emit another event.

# COMMAND ----------
def compute_sma_with_signals(silver_df):
    """Return full SMA/signal frame (for verification) and the published crossover events frame."""
    order_w = Window.partitionBy("source", "symbol", "bar_interval").orderBy("bar_date")
    w_50 = order_w.rowsBetween(-49, 0)
    w_200 = order_w.rowsBetween(-199, 0)

    with_sma = (
        silver_df
        .withColumn("session_num", F.row_number().over(order_w))
        .withColumn(
            "sma_50",
            F.when(F.count("close").over(w_50) == 50, F.avg("close").over(w_50)),
        )
        .withColumn(
            "sma_200",
            F.when(F.count("close").over(w_200) == 200, F.avg("close").over(w_200)),
        )
        .withColumn("prev_sma_50", F.lag("sma_50").over(order_w))
        .withColumn("prev_sma_200", F.lag("sma_200").over(order_w))
        .withColumn(
            "signal_type",
            F.when(
                F.col("prev_sma_50").isNotNull()
                & F.col("prev_sma_200").isNotNull()
                & F.col("sma_50").isNotNull()
                & F.col("sma_200").isNotNull(),
                F.when(
                    (F.col("prev_sma_50") <= F.col("prev_sma_200"))
                    & (F.col("sma_50") > F.col("sma_200")),
                    F.lit("golden_cross"),
                ).when(
                    (F.col("prev_sma_50") >= F.col("prev_sma_200"))
                    & (F.col("sma_50") < F.col("sma_200")),
                    F.lit("death_cross"),
                ),
            ),
        )
    )

    events = (
        with_sma
        .where(F.col("signal_type").isNotNull())
        .select(
            "source",
            "symbol",
            "bar_interval",
            "bar_date",
            "sma_50",
            "sma_200",
            "signal_type",
        )
        .orderBy("source", "symbol", "bar_interval", "bar_date")
    )
    return with_sma, events


silver_df = spark.table(silver)
with_sma_df, crossovers_df = compute_sma_with_signals(silver_df)

# Publish table deterministically even when zero crossover events occur.
crossovers_df.createOrReplaceTempView("hw1_gold_crossovers_src")
spark.sql(f"""
CREATE OR REPLACE TABLE {gold_crossovers} (
  source STRING NOT NULL,
  symbol STRING NOT NULL,
  bar_interval STRING NOT NULL,
  bar_date DATE NOT NULL,
  sma_50 DOUBLE NOT NULL,
  sma_200 DOUBLE NOT NULL,
  signal_type STRING NOT NULL
) USING DELTA
""")
spark.sql(f"""
INSERT INTO {gold_crossovers}
SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type
FROM hw1_gold_crossovers_src
ORDER BY source, symbol, bar_interval, bar_date
""")

published_crossovers = spark.table(gold_crossovers)
print(f"Gold crossovers table ({gold_crossovers}): {published_crossovers.count()} event(s).")
display(published_crossovers.orderBy("source", "symbol", "bar_interval", "bar_date"))

# Preview session counts per ticker to verify >= 201 observed sessions.
display(
    silver_df.groupBy("source", "symbol", "bar_interval")
    .agg(
        F.count("*").alias("accepted_sessions"),
        F.min("bar_date").alias("min_date"),
        F.max("bar_date").alias("max_date"),
    )
    .orderBy("source", "symbol", "bar_interval")
)
