# Spark Homework 1: Data Quality & Crossover Signals (Lakeflow Pipeline)

End-to-end Databricks pipeline built from [Spark Lab 1](https://github.com/EcZachly/medallion-architecture-lab) that ingests daily Yahoo Finance bars for `AAPL`, `MSFT`, and `NVDA`, enforces ordered Silver data quality checks with quarantine routing and warning reporting, and publishes Gold monthly summaries and daily SMA crossover signals (`golden_cross` / `death_cross`).

## Deliverables

| File | Purpose |
| --- | --- |
| `01_bronze.py` | Bronze notebook: fetches Yahoo Finance `1d` bars via `fetch_yahoo.py`, writes `<prefix>_bronze`, exposes `batch_id` via `taskValues` and `dbutils.notebook.exit`. |
| `fetch_yahoo.py` | Local helper module imported by `01_bronze.py`. |
| `02_silver.py` | Silver notebook: collapses exact duplicates, runs ordered DQ checks (baseline → `weekend_session` → `fractional_volume` → `conflicting_bar_key`), reports `zero_volume` warning after conflict handling, replaces `<prefix>_quarantine` per batch, and merges accepted rows into `<prefix>_silver`. |
| `03_gold.py` | Gold notebook: reads only `<prefix>_silver` and deterministically publishes `<prefix>_gold_monthly` and `<prefix>_gold_crossovers`. |
| `00_run_pipeline.py` | Single runnable **driver notebook** entry point chaining Bronze → Silver → Gold with automatic `batch_id` handoff. |
| `databricks_job.json` | Runnable **Databricks Job definition** with task dependencies (`bronze` → `silver` → `gold`), `yfinance==1.9.0` serverless environment, and `{{tasks.bronze.values.batch_id}}` handoff. |
| `inline_checks.py` | Isolated Spark checks covering every Silver DQ rule, warning ordering, and Gold crossover boundary/edge cases without touching live tables. |
| `lake-flow.md` | Renderable Mermaid diagram tracing Yahoo Finance → Bronze → Silver checks → Quarantine / Silver → Gold tables, including traced examples. |
| `evidence.md` | Run settings, verification queries, replay checklist, and inline check summary. |

## Setup & Launch Instructions (Databricks Free Edition)

1. Import this repository into a Databricks Git folder (or upload all `.py` files together into one workspace folder, keeping `fetch_yahoo.py` next to `01_bronze.py`).
2. Use **Serverless** compute. In `01_bronze.py`'s Environment pane, add `yfinance==1.9.0` and click **Apply** (also configured automatically in `databricks_job.json`).
3. Choose a writable Unity Catalog `catalog` and `schema`, and a fresh `prefix` (default: `stock_hw1`).
4. Run the pipeline from **one** entry point:
   - **Option A — Driver Notebook:** Open `00_run_pipeline.py`, verify widgets (`catalog`, `schema`, `prefix`, `symbols=AAPL,MSFT,NVDA`, `start=2025-01-01`, `end=2026-12-27`, `inject_bad_bar=no`, `run_storage_lab=no`), and click **Run all**.
   - **Option B — Databricks Job:** Create a job from `databricks_job.json` (updating `notebook_path` to your workspace folder path if needed) and click **Run now**.
5. Run `inline_checks.py` separately to verify all synthetic edge cases without affecting live tables.
6. To replay the run without refetching Yahoo Finance data, run `02_silver.py` with the recorded `batch_id`, then run `03_gold.py` with the same `catalog`, `schema`, and `prefix`.
