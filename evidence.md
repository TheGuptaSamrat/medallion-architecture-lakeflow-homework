# Evidence: Spark Homework 1 — Lakeflow Pipeline

> **Status:** Code, job definition, driver notebook, inline checks, and lake flow diagram are complete. Live Databricks run outputs and replay verification below are pending execution in Databricks Free Edition (serverless compute).

## 1. Run Settings

| Parameter | Value |
| --- | --- |
| `catalog` | `<YOUR_UC_CATALOG>` (e.g., `workspace`) |
| `schema` | `<YOUR_UC_SCHEMA>` (e.g., `default`) |
| `prefix` | `stock_hw1` (fresh prefix) |
| `symbols` | `AAPL,MSFT,NVDA` |
| `start` | `2025-01-01` |
| `end` (exclusive) | `2026-12-27` |
| `inject_bad_bar` | `no` |
| `run_storage_lab` | `no` |
| Bronze `batch_id` | `<PASTE_BATCH_ID_FROM_BRONZE_RUN>` |

## 2. Pipeline Execution (Bronze → Silver → Gold)

Run either:
- **Driver notebook:** `00_run_pipeline.py`
- **Databricks Job:** `databricks_job.json`

Record:
- Bronze snapshot confirmation (`<prefix>_bronze` row count for `batch_id`).
- Silver confirmation that it processed the same `batch_id`.
- Silver accepted daily bar counts per ticker (`>= 201` bars each), sample dates, and volumes.
- Quarantine counts by `reject_reason` for `batch_id` (or `0` rejects).
- `zero_volume` warning count for `batch_id` (reported even if `0`).

## 3. Gold Monthly Reconciliation

Pick one ticker and month and verify:

```sql
-- Silver ground truth
SELECT symbol, trunc(bar_date, 'MONTH') AS bar_month,
       count(*) AS silver_sessions, sum(volume) AS silver_volume
FROM `<catalog>`.`<schema>`.`stock_hw1_silver`
WHERE symbol = 'AAPL' AND trunc(bar_date, 'MONTH') = DATE '2026-01-01'
GROUP BY 1, 2;

-- Published Gold monthly
SELECT symbol, bar_month, observed_sessions, total_volume
FROM `<catalog>`.`<schema>`.`stock_hw1_gold_monthly`
WHERE symbol = 'AAPL' AND bar_month = DATE '2026-01-01';
```

## 4. Gold Crossovers Verification

```sql
SELECT *
FROM `<catalog>`.`<schema>`.`stock_hw1_gold_crossovers`
ORDER BY source, symbol, bar_interval, bar_date;
```

Paste output here (events or empty result).

## 5. Replay Verification (Same `batch_id`, No Yahoo Refetch)

1. Run `02_silver.py` with `batch_id=<PASTE_BATCH_ID_FROM_BRONZE_RUN>`, `inject_bad_bar=no`, `run_storage_lab=no`.
2. Run `03_gold.py` with the same `catalog`, `schema`, `prefix`.
3. Confirm identical counts before vs. after replay:

| Metric | Before Replay | After Replay | Match? |
| --- | ---: | ---: | --- |
| `<prefix>_silver` row count | | | |
| `<prefix>_quarantine` count (for `batch_id`) | | | |
| Duplicate bar keys in Silver | `0` | `0` | |
| `<prefix>_gold_monthly` row count | | | |
| `<prefix>_gold_monthly` total `observed_sessions` | | | |
| `<prefix>_gold_crossovers` row count | | | |

## 6. Inline Spark Checks (`inline_checks.py`)

Run `inline_checks.py` in Databricks (isolated from live Delta tables). It verifies:
1. Weekend bar (`AAPL`, `2026-01-03`) with fractional volume (`1200.5`) → **only** `weekend_session`.
2. Weekday bar (`AAPL`, `2026-01-05`) with fractional volume (`1200.5`) → `fractional_volume`.
3. Accepted zero-volume weekday bar (`AAPL`, `2026-01-06`, `volume=0.0`) → kept in Silver, warning count `1`, contributes `1` session and `0.0` volume to Gold rollup.
4. Conflicting zero-volume bar (`MSFT`, `2026-01-08`) → both rejected as `conflicting_bar_key`, **does not** increment `zero_volume` warning count.
5. Gold crossover warm-up: session 199 has `sma_200 = NULL`, session 200 has non-null `sma_200` and no signal, session 201 equality emits no signal.
6. Synthetic `golden_cross` and `death_cross` emit once per crossing with no duplicate events on consecutive sessions strictly on the same side.
