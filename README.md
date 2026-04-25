# ma_pipeline — Dagster OSS pipeline for M&A transaction data

A three-layer (ingest → stage → model) Dagster project that reads five CSV files
of M&A transaction data, validates them, and produces analytical tables suitable
for deal-comp, acquirer-profile, and sector-trend analysis.

---

## Quick start

```bash
# 1. Install (creates .venv)
make install

# 2. Launch the UI at http://localhost:3000
make dev
```

In the UI, click **Materialize all** on the asset catalog to run the full
pipeline end-to-end. Or from the CLI:

```bash
make materialize              # non-partitioned: raw + stage + quarantine + 2 rollups
YEAR=2023 make materialize-fct  # one year partition of fct_transactions
```

`dagster dev` auto-loads `.env` from the project root; copy `.env.example`
to `.env` if you want non-default settings.

---

## Architecture

### Asset graph (5 groups)

```
ingest           stage                   quarantine         model
─────────        ─────────────           ────────────       ─────────────────
raw.acquirers    stage.acquirers                            model.fct_transactions           (partitioned: deal_year 2015-2025)
raw.targets  ──▶ stage.targets  ──┐                         model.dim_acquirer_activity
raw.transactions stage.transactions ─▶ quarantine.transactions
raw.acq_fin      stage.acq_fin      ──────────────────────▶ model.sector_trend_summary
raw.sec_mult     stage.sec_mult
```

- **Ingest** reads each CSV verbatim (all columns as strings, no transforms).
  Keeping raw untyped means a malformed date never blocks ingest.
- **Stage** casts types, trims whitespace, normalizes pipe-delimited tags,
  and routes rows that fail validation to a sibling `quarantine_*` asset rather
  than dropping them. Financial sponsors keep NULL financials by default —
  set `ENRICH_SPONSOR_REVENUE=1` to optionally back-fill revenue for the 3
  publicly listed sponsors (KKR, Blackstone, TPG) via Yahoo Finance
  (see [utils/enrichment.py](src/ma_pipeline/utils/enrichment.py)).
- **Model** joins dimensions onto the fact, adds derived columns (tier,
  sector-relative premium, capacity ratios), and emits two rollups.

### Storage — DuckDB

DuckDB chosen because:

- Zero setup (single file, no server — matches the "no external services" rule).
- Native SQL for asset checks, which keeps validation logic readable.
- The same SQL translates cleanly to Snowflake/BigQuery if/when we promote
  the pipeline to a real warehouse; the abstraction we'd swap is the IO
  manager, not the asset code.

Schemas mirror the pipeline layers (`raw.*`, `stage.*`, `quarantine.*`,
`model.*`) — the layer boundary is visible in the warehouse itself.

Schema routing is driven by each asset's explicit `key=dg.AssetKey([schema, name])` declaration, which Dagster's DuckDB IO manager uses to route writes to the correct schema.

### Environment-based resources

`resources/__init__.py` exposes `build_resources()`, called once by
`Definitions`. Switch via `DAGSTER_ENV`:

- `dev` — DuckDB IO manager + DuckDBResource (both point at the same file).
- `prod` — `ProductionWarehouseStub`, which raises `NotImplementedError`
  on use. **Intentional loud failure** — rather than silently falling back
  to DuckDB, the pipeline refuses to run against prod until someone wires
  a real warehouse. This matches the "security defaults fail loudly"
  principle applied to data-correctness defaults.

---

## Data model rationale

### `fct_transactions` — one row per deal

Denormalized. An analyst querying this table shouldn't need to write joins
for the 90% case (deal comps, sector trends, acquirer profiling).

Join strategy:
- `target_*` columns — left-joined from `stage.targets` (static dimension).
- `acquirer_*` columns — left-joined from `stage.acquirers` (static dimension).
- `acquirer_*_at_deal` columns — point-in-time from `acquirer_financials`,
  selecting the latest fiscal year ≤ `deal_year`. Financial sponsors have
  no rows in `acquirer_financials`, so these columns null out for PE buyers —
  **this is correct**, not a DQ bug.
- `sector_median_*` columns — joined from `sector_multiples` on
  (sector, year, quarter) to enable per-deal sector-relative comparisons.

Derived columns:
- `deal_size_tier` — Small (<$100M) / Mid-Market ($100M–$1B) / Large ($1B–$10B) /
  Mega (>$10B). Matches standard IB conventions.
- `ev_ebitda_premium_pct_vs_sector`, `ev_revenue_premium_pct_vs_sector` —
  percent the deal paid above/below the sector benchmark median that quarter.
- `deal_vs_acquirer_revenue_ratio` — capacity indicator; high values flag
  transformative deals.

Partitioned on `deal_year` via a `StaticPartitionsDefinition` over 2015–2025.
Dimension tables aren't partitioned — they're small and cheap to rebuild.

### `dim_acquirer_activity` — one row per acquirer

Historical behavior rollup: total deal count/volume, average multiples paid,
top sector and sector concentration (share of deals in the single largest
sector), preferred deal type, first/last deal dates.

### `sector_trend_summary` — one row per (sector, fiscal_year)

Collapses `fct_transactions` and `sector_multiples` to the same grain so an
analyst can see whether our observed multiples are tracking, leading, or
lagging the broader sector benchmarks.

---

## Data quality findings

A profiling pass identified the issues below. For each, the decision and
handling are recorded; see [src/ma_pipeline/checks/](src/ma_pipeline/checks/)
for the enforced invariants.

| # | Issue | Affected | Decision | Handling |
|---|-------|----------|----------|----------|
| 1 | Target `founded_date` > transaction `announce_date` — target didn't exist when the deal was announced. | 9 transactions | **Quarantine.** An impossible row should not contaminate analytics; preserving it in `quarantine.transactions` with a reason code lets us hand it back to upstream owners. | [assets/stage.py:77](src/ma_pipeline/assets/stage.py#L77) |
| 2 | `acquirers.annual_revenue_mm` disagrees with the latest `acquirer_financials.revenue_mm` by 1–10% for all 20 strategic acquirers. | Dimension vs fact drift | **Treat `acquirer_financials` as source of truth** for time-varying financials. `acquirers.annual_revenue_mm` is useful as a coarse label but not used in derived metrics. | documented only |
| 3 | Financial sponsors (20 rows) have NULL `employee_count` and `annual_revenue_mm` in `acquirers`, and **no rows at all** in `acquirer_financials`. | 20 acquirers | **NULL by design.** Sponsors don't operate companies and don't file public financials. The `financial_sponsors_have_null_financials` WARN check enforces this expectation. Opt-in back-fill of the 3 publicly listed sponsors (KKR, Blackstone, TPG) is available via `ENRICH_SPONSOR_REVENUE=1` — disabled by default to keep the pipeline runnable offline and consistent with the NULL-financials contract. | [utils/enrichment.py](src/ma_pipeline/utils/enrichment.py) |
| 4 | Non-Closed transactions (Pending / Terminated / Withdrawn / Rumored) have NULL `close_date` and `days_to_close`. | 197 transactions | **Expected contract.** Enforced by `outcome_close_date_consistency` check: Closed iff close_date present. | [checks/stage_checks.py:193](src/ma_pipeline/checks/stage_checks.py#L193) |
| 5 | `strategic_rationale_tags` uses `\|` as delimiter; some tag values contain `-` (e.g. `Bolt-on Acquisition`). | All transactions | **Split only on `\|`.** Stage normalizes whitespace around each tag. | [assets/stage.py:93](src/ma_pipeline/assets/stage.py#L93) |

### Checks enforced

**Blocking (ERROR)** — fails the run if violated:

- PK uniqueness: `acquirer_id`, `target_id`, `transaction_id`
- FK integrity: `transactions.target_id → targets`, `transactions.acquirer_id → acquirers`, `acquirer_financials.acquirer_id → acquirers`
- Date logic: `close_date >= announce_date` when both present
- Date logic: `outcome = 'Closed'` iff `close_date` is set (both directions)
- `fct_transactions` grain: one row per `transaction_id`
- `dim_acquirer_activity` grain: one row per `acquirer_id`

**Non-blocking (WARN)** — surfaces outliers without failing the run:

- `fct_transactions.deal_size_tier` coverage
- Financial sponsors (`acquirer_type = 'Financial Sponsor'`) have NULL `annual_revenue_mm` and `employee_count`

All checks pass on the provided dataset after quarantine. Thresholds live
in [constants.py](src/ma_pipeline/constants.py) so they're easy to tune
without touching check code.

---

## Partitions, schedules & sensors

- **Partitions:** `StaticPartitionsDefinition(["2015" … "2025"])` on
  `fct_transactions`, with `metadata={"partition_expr": "deal_year"}` so
  the DuckDB IO manager writes/reads only the current year's slice.
- **Daily schedule #1:** Rebuilds raw + stage + quarantine + both rollups
  at 06:00 UTC.
- **Daily schedule #2:** Rebuilds the *current-year* partition of
  `fct_transactions` at 07:00 UTC (after the non-partitioned refresh).
- **Sensor:** `incoming_csv_sensor` polls `data/incoming/` every hour.
  Cursor tracks max file mtime so re-landed files with the same name
  still trigger. When new files are detected, triggers the
  `refresh_non_partitioned` job with a run-key tied to the mtime
  (prevents accidental duplicate ticks).
- **Sensor:** `email_on_run_success` fires after any successful run and
  sends a plain-text email summary (job name, run ID, tags) via SMTP.
  No-op when `NOTIFY_EMAIL_TO` is not configured.
- **Concurrency:** both jobs cap parallel asset execution at 5 via
  `max_concurrent`. This is a rolling limit — as soon as one asset finishes,
  the next queued asset starts, so all sources complete as fast as possible
  without ever exceeding 5 simultaneous workers. Ingest is only marked
  complete once every asset in the job succeeds.
- **Retries:** failed assets retry up to 2 times with a 30-second delay.
  Only the failed asset retries — unaffected assets in the same run are not
  re-executed.

### Enabling email notifications (testers)

1. Copy `.env.example` → `.env`.
2. Uncomment and fill the `NOTIFY_EMAIL_*` block:

   ```
   NOTIFY_EMAIL_TO=your@email.com
   NOTIFY_SMTP_HOST=smtp.gmail.com
   NOTIFY_SMTP_PORT=587
   NOTIFY_SMTP_USER=sender@gmail.com
   NOTIFY_SMTP_PASSWORD=your_app_password
   ```

   For Gmail, create an **App Password** (not your account password) at
   <https://myaccount.google.com/apppasswords> — requires 2-Step Verification.

3. Restart `make dev`. The `email_on_run_success` sensor starts automatically.
   Trigger any job from the UI and you'll receive an email once it succeeds.

> **Note:** SMTP is used here for simplicity. I have experience configuring
> Dagster's PagerDuty, Slack, and Teams integrations and can extend this
> to whichever channel the team uses.

---

## Known limitations & what I'd change with more time

- **Production warehouse is a stub.** A real Snowflake/BigQuery implementation
  would swap the IO manager + `DuckDBResource`; all asset code is agnostic
  because joins go through SQL, not pandas.
- **Sensor re-runs the full non-partitioned job.** For larger data, the
  sensor should inspect which file arrived and only rematerialize that
  source's downstream — but at current volume (≤500 rows per table) the
  simpler behavior is cheaper to reason about than to optimize.
- **No backfill job for `fct_transactions`.** The partitioned schedule
  handles "today", but a gap in history would need a manual backfill run.
- **Quarantine is a dead end.** Quarantined rows have no automated
  remediation path; ideally they'd route into a ticketing system or at
  least an alert. Dagster's asset sensors on `quarantine.transactions`
  materialization metadata would be the natural hook.
- **No access control on the warehouse.** DuckDB has no user/role concept —
  anyone with file access can read all schemas. On a real warehouse, schema-level
  ACLs (`REVOKE ALL ON SCHEMA raw FROM public`) and row-level security policies
  on `fct_transactions` would restrict deal teams to their own mandates and
  prevent exposure of pre-public (Pending/Rumored) transactions to unauthorised
  users. This is a post-warehouse-swap concern.
- **No real-time acquirer health monitoring.** The pipeline is batch-oriented
  — it captures a strategic acquirer's financials at deal time but has no
  awareness of stock price movements between runs. A significant price drop
  weakens acquisition currency for all-stock deals and may signal deteriorating
  financial health before close. A natural extension would be a Dagster sensor
  polling real-time price feeds (e.g. `yfinance` or a market data API) for
  publicly listed strategic acquirers, comparing current price against the price
  at `announce_date`, and emailing the deal team when the drop exceeds a
  configurable threshold. This would wire into the existing
  `email_on_run_success` notification infrastructure with minimal additional
  code.
- **No compute cost controls.** With more visibility into the target compute
  engine I would consider per-asset memory allocation, connection pool sizing,
  and automatic cluster downsize/termination during off-peak hours to reduce
  idle spend.
- **No query performance tuning.** With more visibility into data volume and
  query patterns I would introduce partitioning, bucketing, indexing, and
  broadcast join hints on the model layer to reduce shuffle and improve
  processing time at scale.
- **Employee count is captured but not surfaced analytically.** The dataset
  includes `employee_count` for each company. This field could be used to
  track workforce growth per company and sector over time, enabling analytical
  decisions such as identifying high-growth acquisition targets, benchmarking
  operational scale at deal time, or spotting sector-level hiring trends quarter
  over quarter.
- **No natural language query interface.** A thin AI layer over the model
  tables would let bankers ask questions directly without writing SQL — e.g.
  *"Which PE firms paid the highest premiums to sector benchmarks in Healthcare
  deals over $500M in the last 3 years?"* — and get structured answers back.
  The denormalized `fct_transactions` schema is well-suited for this: the
  derived columns and consistent naming reduce the ambiguity that typically
  trips LLM-generated SQL. This would be a lightweight API (FastAPI + an LLM
  with function-calling) sitting in front of DuckDB, with no changes to the
  pipeline itself.

---

## Project layout

```
ma_pipeline/
├── data/                       # five source CSVs + data/incoming/ (sensor watches this)
├── src/ma_pipeline/
│   ├── assets/
│   │   ├── ingest.py           # raw_* — verbatim CSV reads
│   │   ├── stage.py            # stg_* + quarantine_transactions (multi_asset)
│   │   └── model.py            # fct_transactions (partitioned) + 2 rollups
│   ├── checks/
│   │   ├── stage_checks.py     # 9 stage-layer checks (PK, FK, date logic, sponsor nulls)
│   │   └── model_checks.py     # 3 model-layer checks
│   ├── resources/__init__.py   # env-based resource factory (dev=DuckDB, prod=stub)
│   ├── utils/
│   │   ├── cleansing.py        # trim / parse_dates / to_numeric / split_quarantine
│   │   ├── enrichment.py       # tier_deal_size / pct_vs_benchmark / fill_public_revenue
│   │   └── metadata.py         # per-asset metadata pack (row count, null %, preview)
│   ├── constants.py            # schemas, partition keys, thresholds
│   ├── partitions.py           # StaticPartitionsDefinition(years)
│   ├── jobs.py                 # asset jobs for the two schedules
│   ├── schedules.py            # daily schedules
│   ├── sensors.py              # incoming_csv_sensor — polls data/incoming/ hourly
│   ├── notifications.py        # email_on_run_success sensor + _send_email helper
│   └── definitions.py          # Definitions() — single wiring point
├── tests/                      # pytest for pure helpers
├── pyproject.toml              # pinned: dagster 1.13, dagster-duckdb 0.29, duckdb 1.5
├── Makefile                    # make install / dev / materialize / test / lint / clean
└── .env.example                # DAGSTER_ENV, DUCKDB_PATH, INCOMING_DIR, NOTIFY_EMAIL_*
```

---

## Deploying to Dagster+ (Cloud)

A `dagster_cloud.yaml` is included at the project root. It is ready to use
with no code changes — all assets, checks, jobs, schedules, and sensors are
OSS-compatible and run as-is on Dagster+.

Steps to activate are documented inside [dagster_cloud.yaml](dagster_cloud.yaml),
covering agent deployment, environment variable configuration, warehouse swap
(`resources/__init__.py`), and RBAC role assignment.

---

## Commands reference

| Command | Purpose |
|---------|---------|
| `make install` | Create .venv and install project |
| `make dev` | Launch Dagster UI (localhost:3000) |
| `make materialize` | Run the full non-partitioned job |
| `YEAR=2023 make materialize-fct` | Rebuild one year partition of `fct_transactions` |
| `ENRICH_SPONSOR_REVENUE=1 make dev` | Enable Yahoo Finance revenue back-fill for KKR/BX/TPG at stage time |
| `make test` | Run unit tests |
| `make lint` | Run ruff |
| `make clean` | Remove `.venv` and `warehouse.duckdb` |
