# Lake Flow Diagram

End-to-end data flow for **Spark Homework 1: Data quality for Yahoo Finance bars**, showing the `batch_id` handoff, ordered Silver validation checks, quarantine routing, `zero_volume` warning path, and Gold outputs.

```mermaid
flowchart TD
    YF["Yahoo Finance API\n(yfinance 1.9.0, 1d bars)\nAAPL, MSFT, NVDA"]
    BR["Bronze: 01_bronze.py\nDelta table: &lt;prefix&gt;_bronze\n(insert-only MERGE per batch_id, source, symbol)"]
    BID["batch_id handoff\n(dbutils.jobs.taskValues / notebook.exit)"]

    YF --> BR
    BR --> BID
    BR -->|"raw snapshots\nfiltered by batch_id"| DEDUP["Silver step 0:\nExact-duplicate collapse\ndropDuplicates()"]
    BID -->|"selects batch_id"| DEDUP

    subgraph SILVER["Silver: 02_silver.py — Ordered Quality Checks"]
        DEDUP --> C1["Check 1: Baseline row checks\n• missing_or_unparseable_record\n• invalid_session_date\n• invalid_ohlcv"]
        C1 -->|"pass"| C2["Check 2: Weekend bar check\nsource='yahoo' & bar_interval='1d'\n& dayofweek(bar_date) IN (1, 7)\n→ weekend_session"]
        C2 -->|"pass"| C3["Check 3: Fractional-volume check\nvolume != floor(volume)\n(whole doubles like 0.0, 1200.0 pass)\n→ fractional_volume"]
        C3 -->|"pass"| C4["Check 4: Conflict handling\namong remaining bars\nvalid_versions > 1 per bar key\n→ conflicting_bar_key"]
        C4 -->|"accepted rows"| WARN["Warning check (post-conflict):\nzero_volume count (volume = 0)\nAlways reported even when 0"]
    end

    C1 -->|"fail (1 reason)"| Q["Quarantine Delta table\n&lt;prefix&gt;_quarantine\n(REPLACE WHERE batch_id = :batch)\nStores reject_reason + batch_id"]
    C2 -->|"fail (1 reason)"| Q
    C3 -->|"fail (1 reason)"| Q
    C4 -->|"fail (1 reason)"| Q

    WARN -->|"accepted bars (incl. zero_volume)\nMERGE on (source, symbol, bar_interval, bar_date)\nNOT NULL + CHECK valid_ohlcv"| S["Silver Delta table\n&lt;prefix&gt;_silver"]

    S -->|"ONLY accepted Silver rows"| GM_CALC["Monthly Rollup\nGROUP BY source, symbol,\nbar_interval, trunc(bar_date, 'MONTH')"]
    S -->|"ONLY accepted Silver rows"| GC_CALC["Daily SMA Crossover Calculation\nsma_50 & sma_200 over observed sessions\nCompare prev vs current session"]

    GM_CALC --> GM["Gold Monthly Delta table\n&lt;prefix&gt;_gold_monthly"]
    GC_CALC --> GC["Gold Crossovers Delta table\n&lt;prefix&gt;_gold_crossovers\n(golden_cross / death_cross)"]

    %% Traced example paths (inline checks)
    EX_WK["[Inline check example]\nAAPL Sat 2026-01-03, vol=1200.5\nHits Check 2 FIRST → ONLY weekend_session\n(never reaches Check 3 or Silver/Gold)"]
    EX_WK -.->|"traced path"| C2
    EX_WK -.->|"routed with batch_id"| Q

    EX_ZV["[Inline check example]\nAAPL Tue 2026-01-06, vol=0.0\nPasses Checks 1–4 → zero_volume warning = 1\nReaches Silver → +1 observed_session, +0 volume in Gold"]
    EX_ZV -.->|"traced path"| WARN
    EX_ZV -.->|"kept & counted"| GM
```

## Routing guarantees

- **Quarantine isolation:** `<prefix>_quarantine` never feeds `<prefix>_gold_monthly` or `<prefix>_gold_crossovers`.
- **Single reject reason per row:** Each rejected row receives the first failing rule in order: `missing_or_unparseable_record` → `invalid_session_date` → `invalid_ohlcv` → `weekend_session` → `fractional_volume` → `conflicting_bar_key`.
- **Post-conflict warning count:** `zero_volume` is counted only on accepted bars after conflict handling, so a conflicting zero-volume row does not inflate the warning count.
