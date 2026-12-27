# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline driver: run Bronze -> Silver -> Gold
# MAGIC Single runnable entry point that executes `01_bronze`, `02_silver`, and `03_gold` in order
# MAGIC with the same `catalog`, `schema`, and `prefix`. Passes the `batch_id` returned by Bronze
# MAGIC directly into Silver. If any stage raises an error, execution stops immediately and
# MAGIC downstream stages do not run.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_hw1",
    "symbols": "AAPL,MSFT,NVDA",
    "start": "2025-01-01",
    "end": "2026-12-27",
    "snapshot_file": "",
    "inject_bad_bar": "no",
    "run_storage_lab": "no",
    "timeout_seconds": "600",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
prefix = dbutils.widgets.get("prefix").strip()
symbols = dbutils.widgets.get("symbols").strip()
start = dbutils.widgets.get("start").strip()
end = dbutils.widgets.get("end").strip()
snapshot_file = dbutils.widgets.get("snapshot_file").strip()
inject_bad_bar = dbutils.widgets.get("inject_bad_bar").strip()
run_storage_lab = dbutils.widgets.get("run_storage_lab").strip()
timeout_seconds = int(dbutils.widgets.get("timeout_seconds").strip() or "600")

common_params = {"catalog": catalog, "schema": schema, "prefix": prefix}

print("=== Stage 1/3: Bronze (01_bronze) ===")
batch_id = dbutils.notebook.run(
    "./01_bronze",
    timeout_seconds,
    {
        **common_params,
        "symbols": symbols,
        "start": start,
        "end": end,
        "snapshot_file": snapshot_file,
    },
).strip()
if not batch_id:
    raise RuntimeError("Bronze did not return a batch_id; aborting before Silver.")
print(f"Bronze succeeded with batch_id: {batch_id}")

print("=== Stage 2/3: Silver (02_silver) ===")
dbutils.notebook.run(
    "./02_silver",
    timeout_seconds,
    {
        **common_params,
        "batch_id": batch_id,
        "inject_bad_bar": inject_bad_bar,
        "run_storage_lab": run_storage_lab,
    },
)
print(f"Silver succeeded for batch_id: {batch_id}")

print("=== Stage 3/3: Gold (03_gold) ===")
dbutils.notebook.run(
    "./03_gold",
    timeout_seconds,
    common_params,
)
print("Gold succeeded.")

print("\n=== Pipeline Summary ===")
print(f"catalog={catalog}, schema={schema}, prefix={prefix}")
print(f"symbols={symbols}, start={start}, end_exclusive={end}")
print(f"batch_id={batch_id}")
print(f"inject_bad_bar={inject_bad_bar}, run_storage_lab={run_storage_lab}")
