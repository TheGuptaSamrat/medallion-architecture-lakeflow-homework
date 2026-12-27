# Databricks notebook source
# MAGIC %md
# MAGIC # Inline Spark Checks (Isolated from Live Tables)
# MAGIC Exercises every Silver DQ rule and Gold crossover edge case using inline Spark DataFrames,
# MAGIC **without** touching any live Bronze, Silver, Quarantine, or Gold Delta tables.
# MAGIC
# MAGIC Run this notebook on Databricks serverless compute after uploading it alongside `02_silver.py`
# MAGIC and `03_gold.py`.

# COMMAND ----------
from datetime import date, timedelta
from pyspark.sql import functions as F, Window

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Silver validation & warning checks
# MAGIC Exact same ordering and rules as `02_silver.py`:
# MAGIC 1. `dropDuplicates()`
# MAGIC 2. Baseline row checks (`missing_or_unparseable_record`, `invalid_session_date`, `invalid_ohlcv`)
# MAGIC 3. Weekend check (`weekend_session`)
# MAGIC 4. Fractional-volume check (`fractional_volume`)
# MAGIC 5. Conflict handling (`conflicting_bar_key`)
# MAGIC 6. `zero_volume` warning count counted **after** conflict handling

# COMMAND ----------
PRICES = ("open", "high", "low", "close", "volume")
KEY = ("source", "symbol", "bar_interval", "bar_date")
COLUMNS = (*KEY, *PRICES)
FINITE_EXPR = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)
VALID_OHLCV_EXPR = f"""
  {FINITE_EXPR}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""


def classify_bars(raw_bars, batch_id_value):
    is_yahoo_1d = (F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")
    is_weekend = is_yahoo_1d & F.dayofweek("bar_date").isin(1, 7)
    is_fractional_volume = is_yahoo_1d & (F.col("volume") != F.floor("volume"))

    classified = (
        raw_bars.dropDuplicates()
        .withColumn(
            "reject_reason",
            F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
             .when(~F.coalesce(F.expr("""
                 raw_date = CAST(bar_date AS STRING)
                 AND bar_date >= CAST(requested_from AS DATE)
                 AND bar_date < CAST(requested_to_exclusive AS DATE)
             """), F.lit(False)), F.lit("invalid_session_date"))
             .when(~F.coalesce(F.expr(VALID_OHLCV_EXPR), F.lit(False)), F.lit("invalid_ohlcv"))
             .when(is_weekend, F.lit("weekend_session"))
             .when(is_fractional_volume, F.lit("fractional_volume"))
        )
        .withColumn(
            "valid_versions",
            F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*KEY)),
        )
        .withColumn(
            "reject_reason",
            F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
                   F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason"))
        )
    )
    accepted_df = classified.where("reject_reason IS NULL").select(*COLUMNS)
    rejected_df = classified.where("reject_reason IS NOT NULL").select(
        *COLUMNS, "raw_date", "reject_reason", F.lit(batch_id_value).alias("batch_id"),
    )
    zero_vol_count = accepted_df.where(F.col("volume") == 0).count()
    return accepted_df, rejected_df, zero_vol_count


inline_rows = [
    # 1. Weekend bar (Saturday 2026-01-03) WITH fractional volume -> MUST be ONLY weekend_session
    ("yahoo", "AAPL", "1d", "2026-01-01", "2026-01-10", False, "2026-01-03", 100.0, 102.0, 99.0, 101.0, 1200.5, date(2026, 1, 3)),
    # 2. Weekday bar (Monday 2026-01-05) WITH fractional volume -> MUST be fractional_volume
    ("yahoo", "AAPL", "1d", "2026-01-01", "2026-01-10", False, "2026-01-05", 100.0, 102.0, 99.0, 101.0, 1200.5, date(2026, 1, 5)),
    # 3. Accepted zero-volume weekday bar (Tuesday 2026-01-06) -> KEPT in Silver, counted in warning
    ("yahoo", "AAPL", "1d", "2026-01-01", "2026-01-10", False, "2026-01-06", 100.0, 102.0, 99.0, 101.0, 0.0, date(2026, 1, 6)),
    # 4. Whole-valued double volume (Wednesday 2026-01-07) -> ACCEPTED
    ("yahoo", "AAPL", "1d", "2026-01-01", "2026-01-10", False, "2026-01-07", 101.0, 103.0, 100.0, 102.0, 1200.0, date(2026, 1, 7)),
    # 5. Exact duplicate of row 4 -> collapsed to 1 accepted row
    ("yahoo", "AAPL", "1d", "2026-01-01", "2026-01-10", False, "2026-01-07", 101.0, 103.0, 100.0, 102.0, 1200.0, date(2026, 1, 7)),
    # 6. Conflicting bar key with zero volume (Thursday 2026-01-08) -> both rejected as conflicting_bar_key;
    #    MUST NOT inflate zero_volume warning count!
    ("yahoo", "MSFT", "1d", "2026-01-01", "2026-01-10", False, "2026-01-08", 200.0, 202.0, 199.0, 201.0, 0.0, date(2026, 1, 8)),
    ("yahoo", "MSFT", "1d", "2026-01-01", "2026-01-10", False, "2026-01-08", 200.0, 205.0, 199.0, 204.0, 500.0, date(2026, 1, 8)),
    # 7. Baseline invalid OHLCV (negative volume on Friday 2026-01-09) -> invalid_ohlcv
    ("yahoo", "NVDA", "1d", "2026-01-01", "2026-01-10", False, "2026-01-09", 50.0, 52.0, 49.0, 51.0, -1.0, date(2026, 1, 9)),
    # 8. Missing/unparseable record -> missing_or_unparseable_record
    ("yahoo", "NVDA", "1d", "2026-01-01", "2026-01-10", True, None, None, None, None, None, None, None),
    # 9. Out-of-range date -> invalid_session_date
    ("yahoo", "NVDA", "1d", "2026-01-01", "2026-01-10", False, "2026-01-10", 50.0, 52.0, 49.0, 51.0, 100.0, date(2026, 1, 10)),
]

inline_schema = """
  source string, symbol string, bar_interval string,
  requested_from string, requested_to_exclusive string,
  missing_record boolean, raw_date string,
  open double, high double, low double, close double, volume double,
  bar_date date
"""
raw_inline = spark.createDataFrame(inline_rows, inline_schema)
acc_inline, rej_inline, warn_inline = classify_bars(raw_inline, "inline-test-batch-001")

print("=== Inline Silver: Accepted Rows ===")
display(acc_inline.orderBy("symbol", "bar_date"))
print("=== Inline Silver: Rejected Rows ===")
display(rej_inline.orderBy("symbol", "bar_date", "reject_reason"))
print(f"=== Inline Silver: zero_volume warning count (expected 1, NOT 2) = {warn_inline} ===")

# Assertions
weekend_reasons = [
    r.reject_reason for r in rej_inline.where("symbol = 'AAPL' AND bar_date = DATE '2026-01-03'").collect()
]
assert weekend_reasons == ["weekend_session"], f"Expected ['weekend_session'], got {weekend_reasons}"

frac_reasons = [
    r.reject_reason for r in rej_inline.where("symbol = 'AAPL' AND bar_date = DATE '2026-01-05'").collect()
]
assert frac_reasons == ["fractional_volume"], f"Expected ['fractional_volume'], got {frac_reasons}"

assert warn_inline == 1, f"Expected zero_volume warning count 1 (after conflict handling), got {warn_inline}"

# Confirm accepted zero-volume bar contributes 1 session and 0 volume to monthly rollup
aapl_rollup = (
    acc_inline.where("symbol = 'AAPL' AND bar_date = DATE '2026-01-06'")
    .agg(F.count("*").alias("observed_sessions"), F.sum("volume").alias("total_volume"))
    .first()
)
assert aapl_rollup.observed_sessions == 1 and aapl_rollup.total_volume == 0.0
print("PASSED: Inline zero-volume bar contributes 1 session and 0.0 volume to Gold rollup.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Gold crossover edge-case checks
# MAGIC Verifies:
# MAGIC - Warm-up rows (sessions 1..200) emit NO events (session 200 is the first with `sma_200`).
# MAGIC - Session 201 is the first session that can emit a signal.
# MAGIC - `golden_cross`: `prev_sma_50 <= prev_sma_200` and `sma_50 > sma_200`.
# MAGIC - `death_cross`: `prev_sma_50 >= prev_sma_200` and `sma_50 < sma_200`.
# MAGIC - Equality on current session does NOT emit an event.
# MAGIC - Consecutive sessions strictly on the same side do NOT emit duplicate events.

# COMMAND ----------
def compute_sma_with_signals(silver_df):
    order_w = Window.partitionBy("source", "symbol", "bar_interval").orderBy("bar_date")
    w_50 = order_w.rowsBetween(-49, 0)
    w_200 = order_w.rowsBetween(-199, 0)

    with_sma = (
        silver_df
        .withColumn("session_num", F.row_number().over(order_w))
        .withColumn("sma_50", F.when(F.count("close").over(w_50) == 50, F.avg("close").over(w_50)))
        .withColumn("sma_200", F.when(F.count("close").over(w_200) == 200, F.avg("close").over(w_200)))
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
        with_sma.where(F.col("signal_type").isNotNull())
        .select("source", "symbol", "bar_interval", "bar_date", "sma_50", "sma_200", "signal_type")
        .orderBy("source", "symbol", "bar_interval", "bar_date")
    )
    return with_sma, events


def make_weekdays(start_date, n):
    days = []
    cur = start_date
    while len(days) < n:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


# Build a 250-session synthetic series designed to trigger:
#   - flat warmup (sessions 1..199): close = 100.0 (sma_50 == sma_200 on session 200 -> no signal)
#   - session 200: close = 100.0 -> sma_50=100, sma_200=100 (first full sma_200, prev_sma_200 is NULL -> no signal)
#   - session 201: close = 100.0 -> equality stays 100 == 100 -> no signal
#   - session 202: close = 200.0 -> sma_50=102.0 > sma_200=100.5 -> GOLDEN CROSS
#   - sessions 203..205: close = 200.0 -> stays strictly above -> NO duplicate event
#   - sessions 206..250: close = 50.0 -> sma_50 drops strictly below sma_200 -> DEATH CROSS
dates = make_weekdays(date(2025, 1, 2), 250)
closes = [100.0] * 201 + [200.0] * 4 + [50.0] * 45

synth_rows = [
    ("yahoo", "SYNTH", "1d", d, c, c + 1.0, c - 1.0, c, 1000.0)
    for d, c in zip(dates, closes)
]
synth_df = spark.createDataFrame(
    synth_rows,
    "source string, symbol string, bar_interval string, bar_date date, "
    "open double, high double, low double, close double, volume double",
)

with_sma_synth, events_synth = compute_sma_with_signals(synth_df)

print("=== Inline Gold: Warm-up & Equality Boundary (sessions 199..204) ===")
display(
    with_sma_synth.where(F.col("session_num").between(199, 204))
    .select("session_num", "bar_date", "close", "prev_sma_50", "prev_sma_200", "sma_50", "sma_200", "signal_type")
    .orderBy("session_num")
)

print("=== Inline Gold: Emitted Crossover Events ===")
display(
    with_sma_synth.where(F.col("signal_type").isNotNull())
    .select("session_num", "bar_date", "prev_sma_50", "prev_sma_200", "sma_50", "sma_200", "signal_type")
    .orderBy("session_num")
)

emitted = [(r.signal_type, r.bar_date) for r in events_synth.collect()]
assert len(emitted) == 2, f"Expected 2 crossover events (golden + death), got {emitted}"
assert emitted[0][0] == "golden_cross", f"Expected golden_cross first, got {emitted}"
assert emitted[1][0] == "death_cross", f"Expected death_cross second, got {emitted}"
assert with_sma_synth.where("session_num <= 200 AND signal_type IS NOT NULL").count() == 0
assert with_sma_synth.where("session_num = 200 AND sma_200 IS NOT NULL").count() == 1
assert with_sma_synth.where("session_num = 199 AND sma_200 IS NOT NULL").count() == 0
print("PASSED: All inline Gold crossover checks succeeded.")
