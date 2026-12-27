# Evidence: Spark Homework 1 — Lakeflow Pipeline

All pipeline runs, SQL checks, replay checks, and inline Spark checks were executed on **Databricks Free Edition** (`https://dbc-21ab6a9d-a042.cloud.databricks.com/`) using **Serverless** compute and the **Serverless Starter Warehouse**.

## 1. Run Settings

| Parameter | Value |
| --- | --- |
| Workspace | `https://dbc-21ab6a9d-a042.cloud.databricks.com/` (Databricks Free Edition) |
| Compute | Serverless (notebook runs) + Serverless Starter Warehouse (SQL checks) |
| `catalog` | `workspace` |
| `schema` | `default` |
| `prefix` | `stock_hw1` (fresh prefix) |
| `symbols` | `AAPL,MSFT,NVDA` |
| `start` | `2025-01-01` |
| `end` (exclusive) | `2026-12-27` |
| `snapshot_file` | `/Workspace/Users/samrat.gupta@outlook.com/medallion-architecture-lakeflow-homework/data/yahoo_snapshots_2025-01-01_2026-12-27.json` (real Yahoo Finance daily bars fetched locally due to Free Edition outbound DNS block) |
| `inject_bad_bar` | `no` |
| `run_storage_lab` | `no` |
| Bronze `batch_id` | `a3c4a23d71a269b177d83c39858be4a330f7e9e581b47689df1d7136b5b56b4e` |
| GitHub Fork | `https://github.com/TheGuptaSamrat/medallion-architecture-lakeflow-homework` (commit `007044b`) |

## 2. Failure-Handling Check (Live Egress Attempt)

When `00_run_pipeline.py` was first run with `snapshot_file=""` (live `yfinance==1.9.0` installed in `01_bronze` Environment version 2), Databricks Free Edition blocked outbound DNS to Yahoo Finance:

```text
=== Stage 1/3: Bronze (01_bronze) ===
Py4JJavaError: An error occurred while calling NotebookRun.
RuntimeError: Yahoo Finance download failed (DNSError: Failed to perform, curl: (6) Could not resolve host: query2.finance.yahoo.com (DNS server refused query).).
```

- `01_bronze` failed (Job ID `20801954456431`, Task run ID `664597897063509`, 40s).
- **Downstream stages (`02_silver`, `03_gold`) did NOT run**, confirming fail-fast pipeline wiring.

## 3. End-to-End Pipeline Execution (`00_run_pipeline.py`)

Real Yahoo Finance daily bars (`AAPL`, `MSFT`, `NVDA`, `2025-01-01` to `2026-12-27` exclusive, 497 bars each) were loaded via `snapshot_file` using the exact same snapshot schema and SHA-256 `batch_id` calculation from `fetch_yahoo.py`.

All three stages succeeded (`01_bronze` 38s, `02_silver` 33s, `03_gold` 23s):

```text
=== Stage 1/3: Bronze (01_bronze) ===
Bronze succeeded with batch_id: a3c4a23d71a269b177d83c39858be4a330f7e9e581b47689df1d7136b5b56b4e
=== Stage 2/3: Silver (02_silver) ===
Silver succeeded for batch_id: a3c4a23d71a269b177d83c39858be4a330f7e9e581b47689df1d7136b5b56b4e
=== Stage 3/3: Gold (03_gold) ===
Gold succeeded.

=== Pipeline Summary ===
catalog=workspace, schema=default, prefix=stock_hw1
symbols=AAPL,MSFT,NVDA, start=2025-01-01, end_exclusive=2026-12-27
batch_id=a3c4a23d71a269b177d83c39858be4a330f7e9e581b47689df1d7136b5b56b4e
inject_bad_bar=no, run_storage_lab=no
```

### Silver Output (`workspace.default.stock_hw1_silver` & `stock_hw1_quarantine`)

| source | symbol | bar_interval | accepted_sessions | min_date | max_date |
| --- | --- | --- | ---: | --- | --- |
| `yahoo` | `AAPL` | `1d` | `497` | `2025-01-02` | `2026-12-24` |
| `yahoo` | `MSFT` | `1d` | `497` | `2025-01-02` | `2026-12-24` |
| `yahoo` | `NVDA` | `1d` | `497` | `2025-01-02` | `2026-12-24` |

- Total Silver rows: **`1491`**
- Quarantine rows for batch `a3c4a23d71a269b177d83c39858be4a330f7e9e581b47689df1d7136b5b56b4e`: **`0`** (`No rows returned`)
- `zero_volume` warning count for batch: **`0`** (reported even when zero)

### Gold Monthly Output (`workspace.default.stock_hw1_gold_monthly`)

- Total monthly rows: **`72`** covering **`1491`** Silver bars (exact reconciliation).

## 4. Gold Monthly Reconciliation (`AAPL`, `2026-01-01`)

| Source Table | symbol | bar_month | sessions | total_volume |
| --- | --- | --- | ---: | ---: |
| `workspace.default.stock_hw1_silver` | `AAPL` | `2026-01-01` | `20` | `1040017300` |
| `workspace.default.stock_hw1_gold_monthly` | `AAPL` | `2026-01-01` | `20` | `1040017300` |

**Exact match** on both `observed_sessions` (`20`) and `total_volume` (`1040017300`).

## 5. Gold Crossovers Verification (`workspace.default.stock_hw1_gold_crossovers`)

Published **3 live crossover events** (both `golden_cross` and `death_cross` occurred on real market data):

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | ---: | ---: | --- |
| `yahoo` | `MSFT` | `1d` | `2026-01-21` | `482.7220001220703` | `482.97559982299805` | `death_cross` |
| `yahoo` | `MSFT` | `1d` | `2026-08-31` | `433.2103985595703` | `431.1686993408203` | `golden_cross` |
| `yahoo` | `NVDA` | `1d` | `2026-11-27` | `202.27740173339845` | `202.67630027770997` | `death_cross` |

## 6. Replay Verification (Same `batch_id`, No Yahoo Refetch)

Replayed `02_silver.py` with `batch_id=a3c4a23d71a269b177d83c39858be4a330f7e9e581b47689df1d7136b5b56b4e`, `inject_bad_bar=no`, `run_storage_lab=no`, then reran `03_gold.py`:

| Metric | Before Replay | After Replay | Match? |
| --- | ---: | ---: | --- |
| `stock_hw1_silver` row count | `1491` | `1491` | Yes |
| `stock_hw1_quarantine` count (for `batch_id`) | `0` | `0` | Yes |
| Duplicate bar keys in Silver | `0` | `0` | Yes |
| `stock_hw1_gold_monthly` row count | `72` | `72` | Yes |
| `stock_hw1_gold_monthly` total `observed_sessions` | `1491` | `1491` | Yes |
| `stock_hw1_gold_crossovers` row count | `3` | `3` | Yes |

## 7. Inline Spark Checks (`inline_checks.py` — Isolated from Live Tables)

Executed on Databricks Serverless compute (`<1s`, `8s`, `3s`). **All assertions passed.**

### Inline Silver Accepted Rows (2 rows)
| source | symbol | bar_interval | bar_date | open | high | low | close | volume |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| `yahoo` | `AAPL` | `1d` | `2026-01-06` | `100` | `102` | `99` | `101` | `0` |
| `yahoo` | `AAPL` | `1d` | `2026-01-07` | `101` | `103` | `100` | `102` | `1200` |

*(Exact duplicate of `2026-01-07` collapsed to 1 row. Accepted zero-volume bar kept in Silver.)*

### Inline Silver Rejected Rows (7 rows)
| symbol | bar_date | volume | reject_reason |
| --- | --- | ---: | --- |
| `AAPL` | `2026-01-03` (Sat) | `1200.5` | `weekend_session` *(only this reason; weekend takes precedence over fractional volume)* |
| `AAPL` | `2026-01-05` (Mon) | `1200.5` | `fractional_volume` |
| `MSFT` | `2026-01-08` | `0` | `conflicting_bar_key` |
| `MSFT` | `2026-01-08` | `500` | `conflicting_bar_key` |
| `NVDA` | `null` | `null` | `missing_or_unparseable_record` |
| `NVDA` | `2026-01-09` | `-1` | `invalid_ohlcv` |
| `NVDA` | `2026-01-10` | `100` | `invalid_session_date` |

- `zero_volume` warning count: **`1`** (expected `1`, NOT `2` — conflicting zero-volume row excluded before warning count).
- `PASSED: Inline zero-volume bar contributes 1 session and 0.0 volume to Gold rollup.`

### Inline Gold Warm-up & Equality Boundary (`sessions 199..204`)
| session_num | bar_date | close | prev_sma_50 | prev_sma_200 | sma_50 | sma_200 | signal_type |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `199` | `2025-10-07` | `100` | `100` | `null` | `100` | `null` | `null` |
| `200` | `2025-10-08` | `100` | `100` | `null` | `100` | `100` | `null` |
| `201` | `2025-10-09` | `100` | `100` | `100` | `100` | `100` | `null` |
| `202` | `2025-10-10` | `200` | `100` | `100` | `102` | `100.5` | `golden_cross` |
| `203` | `2025-10-13` | `200` | `102` | `100.5` | `104` | `101` | `null` |
| `204` | `2025-10-14` | `200` | `104` | `101` | `106` | `101.5` | `null` |

### Inline Gold Emitted Crossover Events (2 rows)
| session_num | bar_date | prev_sma_50 | prev_sma_200 | sma_50 | sma_200 | signal_type |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| `202` | `2025-10-10` | `100` | `100` | `102` | `100.5` | `golden_cross` |
| `214` | `2025-10-28` | `100` | `100` | `99` | `99.75` | `death_cross` |

`PASSED: All inline Gold crossover checks succeeded.`
