# Model Layer Tables

## 1. `fct_transactions`

**Grain:** One row per M&A deal  
**Partitioned by:** `deal_year`

### What it is
The core fact table. Each row represents a single transaction, enriched with attributes from all other sources — target company details, acquirer details, financial capacity at time of deal, and sector benchmark multiples for the quarter the deal was announced.

### Columns of interest

| Column | Description |
|---|---|
| `transaction_id` | Unique deal identifier |
| `deal_year` / `deal_quarter` | When the deal was announced |
| `deal_size_mm` | Total deal value in $millions |
| `deal_size_tier` | Bucketed size: Small / Mid-Market / Large / Mega |
| `ev_ebitda_multiple` | Actual EBITDA multiple paid |
| `ev_revenue_multiple` | Actual revenue multiple paid |
| `target_sector` / `target_sub_sector` | Industry of the target company |
| `target_geography` | Where the target operates |
| `target_ltm_revenue_mm` | Target's last twelve months revenue |
| `target_ebitda_margin_pct` | Target's profitability |
| `acquirer_name` / `acquirer_type` | Who bought it and their type (PE, strategic, etc.) |
| `acquirer_revenue_mm_at_deal` | Acquirer's revenue in the year of the deal |
| `acquirer_ebitda_mm_at_deal` | Acquirer's EBITDA at time of deal |
| `sector_median_ev_ebitda` | What the market was trading at that quarter |
| `ev_ebitda_premium_pct_vs_sector` | % above/below sector benchmark paid on EBITDA multiple |
| `ev_revenue_premium_pct_vs_sector` | % above/below sector benchmark paid on revenue multiple |
| `deal_vs_acquirer_revenue_ratio` | Deal size as a multiple of the acquirer's own revenue |

### Key questions it answers
- Did this acquirer overpay or underpay vs market benchmarks on this deal?
- How large was this deal relative to the buyer's own size (bolt-on vs transformative)?
- What sector/geography were the most active deals in a given year?
- How did a specific acquirer's multiples compare across deals?

---

## 2. `dim_acquirer_activity`

**Grain:** One row per acquirer  
**Partitioned:** No — covers all years

### What it is
A lifetime profile of every acquirer. Collapses all their deals across all years into a single summary row. Useful for understanding buyer behaviour patterns without scanning individual transactions.

### Columns of interest

| Column | Description |
|---|---|
| `acquirer_id` / `acquirer_name` | Acquirer identifier and name |
| `acquirer_type` | PE firm, strategic buyer, etc. |
| `primary_sector_focus` | Acquirer's stated industry focus |
| `total_deal_count` | Total number of deals done (all years) |
| `total_deal_volume_mm` | Total capital deployed across all deals |
| `avg_ev_ebitda_paid` | Average EBITDA multiple paid across all deals |
| `avg_ev_revenue_paid` | Average revenue multiple paid across all deals |
| `first_deal_date` | Date of their earliest deal |
| `last_deal_date` | Date of their most recent deal |
| `top_sector` | The sector they acquire in most frequently |
| `top_sector_share` | Fraction of deals in their top sector (1.0 = specialist, 0.1 = generalist) |
| `preferred_deal_type` | Their most common deal structure (merger, acquisition, buyout, etc.) |

### Key questions it answers
- Who are the most active and highest-volume acquirers?
- Which acquirers consistently pay above-market multiples?
- Is a given acquirer a sector specialist or a generalist?
- Which acquirers have gone quiet (large gap between `last_deal_date` and today)?
- Do PE firms pay more or less than strategic buyers on average?

---

## 3. `sector_trend_summary`

**Grain:** One row per (sector, year)  
**Partitioned:** No — covers all years

### What it is
A market-level view of M&A activity by sector over time. Compares what deals actually transacted at (`observed`) versus what the public market said assets in that sector were worth (`benchmark`). The gap columns surface whether acquirers were paying premiums or getting discounts in each sector each year.

### Columns of interest

| Column | Description |
|---|---|
| `sector` / `fiscal_year` | The grain — e.g. Technology 2021 |
| `deals_observed` | Number of M&A deals in this sector that year |
| `volume_mm` | Total deal value transacted ($millions) |
| `median_ev_ebitda_paid` | Median EBITDA multiple across actual deals |
| `median_ev_revenue_paid` | Median revenue multiple across actual deals |
| `sector_benchmark_median_ev_ebitda` | Median EBITDA multiple from public market comps |
| `sector_benchmark_median_ev_revenue` | Median revenue multiple from public market comps |
| `ev_ebitda_gap_pct` | `(paid - benchmark) / benchmark * 100` — premium (+) or discount (-) on EBITDA |
| `ev_revenue_gap_pct` | Same gap on revenue multiple |

### Key questions it answers
- Was a given year a hot or cold M&A market for a specific sector?
- Which sectors saw acquirers paying the largest premiums vs public comps?
- Which sectors had disciplined pricing (gap near zero)?
- How did deal multiples trend year-over-year vs the benchmark — did they track the market or diverge?
- Did the 2021 tech M&A boom show up as inflated premiums vs benchmarks?

---

## How the three tables relate

```
fct_transactions          — deal-level detail, one row per transaction
    ↓ roll up by acquirer
dim_acquirer_activity     — buyer profile, one row per acquirer
    ↓ roll up by sector + year
sector_trend_summary      — market view, one row per (sector, year)
```

`fct_transactions` is the most granular and the source of truth for individual deal analysis. The other two are pre-aggregated convenience tables that avoid repeated groupby queries across 11 partitions.
