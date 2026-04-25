"""
Model layer: analytical tables that join across staged sources and add
derived columns. Three tables, three different analytical lenses:

- fct_transactions: one row per deal, enriched with dimensions + benchmarks.
- dim_acquirer_activity: one row per acquirer, summarizing historical behavior.
- sector_trend_summary: one row per sector-year, surfacing sector-level momentum.

fct_transactions is partitioned on deal_year so a single year can be
rematerialized without touching the rest. The two summary tables are
unpartitioned — they're cheap rollups that read the full fact table.
"""

import dagster as dg
import pandas as pd
from dagster import AssetExecutionContext

from ma_pipeline.constants import MODEL_SCHEMA, STAGE_SCHEMA
from ma_pipeline.partitions import deal_year_partitions
from ma_pipeline.utils.enrichment import pct_vs_benchmark, tier_deal_size
from ma_pipeline.utils.metadata import frame_metadata

MODEL_GROUP = "model"

_STG_TXN = dg.AssetIn(key=dg.AssetKey([STAGE_SCHEMA, "transactions"]))
_STG_TGT = dg.AssetIn(key=dg.AssetKey([STAGE_SCHEMA, "targets"]))
_STG_ACQ = dg.AssetIn(key=dg.AssetKey([STAGE_SCHEMA, "acquirers"]))
_STG_FIN = dg.AssetIn(key=dg.AssetKey([STAGE_SCHEMA, "acquirer_financials"]))
_STG_SEC = dg.AssetIn(key=dg.AssetKey([STAGE_SCHEMA, "sector_multiples"]))


# ---------------------------------------------------------------------------
# fct_transactions
# ---------------------------------------------------------------------------
@dg.asset(
    key=dg.AssetKey([MODEL_SCHEMA, "fct_transactions"]),
    group_name=MODEL_GROUP,
    partitions_def=deal_year_partitions,
    ins={
        "stg_transactions": _STG_TXN,
        "stg_targets": _STG_TGT,
        "stg_acquirers": _STG_ACQ,
        "stg_acquirer_financials": _STG_FIN,
        "stg_sector_multiples": _STG_SEC,
    },
    io_manager_key="io_manager",
    # partition_expr tells the DuckDB IO manager which column to filter
    # on when loading a single partition. Without this, loading one
    # year's partition would scan the full table.
    metadata={"partition_expr": "deal_year"},
    description="Denormalized M&A fact table. One row per transaction. "
    "Partitioned by deal_year.",
    compute_kind="pandas",
)
def fct_transactions(
    context: AssetExecutionContext,
    stg_transactions: pd.DataFrame,
    stg_targets: pd.DataFrame,
    stg_acquirers: pd.DataFrame,
    stg_acquirer_financials: pd.DataFrame,
    stg_sector_multiples: pd.DataFrame,
) -> dg.Output[pd.DataFrame]:
    partition_year = int(context.partition_key)

    # Filter to just this partition. Upstream stage assets are full
    # snapshots — partitioning happens here, at the model boundary.
    txn = stg_transactions[stg_transactions["deal_year"] == partition_year].copy()

    # Left-join target attributes. Suffixing target_* so column lineage
    # back to the source table is obvious in the UI preview.
    tgt_cols = {
        "sector": "target_sector",
        "sub_sector": "target_sub_sector",
        "geography": "target_geography",
        "ownership_type": "target_ownership_type",
        "ltm_revenue_mm": "target_ltm_revenue_mm",
        "ebitda_margin_pct": "target_ebitda_margin_pct",
        "revenue_growth_pct": "target_revenue_growth_pct",
    }
    tgt_view = stg_targets[["target_id", *tgt_cols.keys()]].rename(columns=tgt_cols)
    txn = txn.merge(tgt_view, on="target_id", how="left")

    # Acquirer attributes.
    acq_cols = {
        "acquirer_name": "acquirer_name",
        "acquirer_type": "acquirer_type",
        "primary_sector_focus": "acquirer_sector_focus",
        "geographic_reach": "acquirer_geographic_reach",
    }
    acq_view = stg_acquirers[["acquirer_id", *acq_cols.keys()]].rename(columns=acq_cols)
    txn = txn.merge(acq_view, on="acquirer_id", how="left")

    # Acquirer financial capacity at time of deal: latest fiscal year
    # <= deal_year. Financial sponsors have no rows in financials, so
    # this left-joins to NaN, which is expected.
    fin = stg_acquirer_financials[stg_acquirer_financials["fiscal_year"] <= partition_year]
    fin_latest = (
        fin.sort_values("fiscal_year")
        .groupby("acquirer_id")
        .tail(1)[["acquirer_id", "revenue_mm", "ebitda_mm", "net_debt_mm", "cash_on_hand_mm"]]
        .rename(
            columns={
                "revenue_mm": "acquirer_revenue_mm_at_deal",
                "ebitda_mm": "acquirer_ebitda_mm_at_deal",
                "net_debt_mm": "acquirer_net_debt_mm_at_deal",
                "cash_on_hand_mm": "acquirer_cash_mm_at_deal",
            }
        )
    )
    txn = txn.merge(fin_latest, on="acquirer_id", how="left")

    # Sector benchmark multiples for the quarter the deal was announced.
    sec = stg_sector_multiples.rename(
        columns={"sector": "target_sector", "fiscal_quarter": "deal_quarter"}
    )[
        [
            "target_sector",
            "fiscal_year",
            "deal_quarter",
            "median_ev_ebitda",
            "median_ev_revenue",
        ]
    ].rename(
        columns={
            "fiscal_year": "deal_year",
            "median_ev_ebitda": "sector_median_ev_ebitda",
            "median_ev_revenue": "sector_median_ev_revenue",
        }
    )
    txn = txn.merge(sec, on=["target_sector", "deal_year", "deal_quarter"], how="left")

    # Derived fields. Tiering + premium/discount vs sector benchmarks +
    # a rough capacity ratio. These are the columns an analyst wants
    # without having to re-derive them per query.
    txn["deal_size_tier"] = tier_deal_size(txn["deal_size_mm"])
    txn["ev_ebitda_premium_pct_vs_sector"] = pct_vs_benchmark(
        txn["ev_ebitda_multiple"], txn["sector_median_ev_ebitda"]
    )
    txn["ev_revenue_premium_pct_vs_sector"] = pct_vs_benchmark(
        txn["ev_revenue_multiple"], txn["sector_median_ev_revenue"]
    )
    txn["deal_vs_acquirer_revenue_ratio"] = (
        txn["deal_size_mm"] / txn["acquirer_revenue_mm_at_deal"]
    ).astype("Float64")

    return dg.Output(txn, metadata=frame_metadata(txn))


# ---------------------------------------------------------------------------
# dim_acquirer_activity — one row per acquirer
# ---------------------------------------------------------------------------
@dg.asset(
    key=dg.AssetKey([MODEL_SCHEMA, "dim_acquirer_activity"]),
    group_name=MODEL_GROUP,
    ins={
        "stg_transactions": _STG_TXN,
        "stg_targets": _STG_TGT,
        "stg_acquirers": _STG_ACQ,
    },
    io_manager_key="io_manager",
    description="Per-acquirer rollup: deal count, volume, sector mix, avg multiples, "
    "first/last deal.",
    compute_kind="pandas",
)
def dim_acquirer_activity(
    stg_transactions: pd.DataFrame,
    stg_targets: pd.DataFrame,
    stg_acquirers: pd.DataFrame,
) -> dg.Output[pd.DataFrame]:
    txn = stg_transactions.merge(
        stg_targets[["target_id", "sector"]].rename(columns={"sector": "target_sector"}),
        on="target_id",
        how="left",
    )

    agg = txn.groupby("acquirer_id").agg(
        total_deal_count=("transaction_id", "count"),
        total_deal_volume_mm=("deal_size_mm", "sum"),
        avg_ev_ebitda_paid=("ev_ebitda_multiple", "mean"),
        avg_ev_revenue_paid=("ev_revenue_multiple", "mean"),
        first_deal_date=("announce_date", "min"),
        last_deal_date=("announce_date", "max"),
    )

    # Sector concentration: share of deals (by count) in each acquirer's
    # top sector. A concentration near 1.0 = one-trick acquirer;
    # near 0.1 = sector-agnostic buyer.
    sector_counts = txn.groupby(["acquirer_id", "target_sector"]).size().reset_index(name="n")
    totals = sector_counts.groupby("acquirer_id")["n"].transform("sum")
    sector_counts["share"] = sector_counts["n"] / totals
    top_sector = (
        sector_counts.sort_values(["acquirer_id", "share"], ascending=[True, False])
        .groupby("acquirer_id")
        .head(1)
        .set_index("acquirer_id")[["target_sector", "share"]]
        .rename(columns={"target_sector": "top_sector", "share": "top_sector_share"})
    )
    agg = agg.join(top_sector)

    # Preferred deal type: mode of deal_type. Stable tiebreak: alphabetical
    # first of most-frequent values so the output is deterministic.
    def _mode(s: pd.Series):
        m = s.mode()
        return sorted(m.tolist())[0] if len(m) else pd.NA

    preferred = txn.groupby("acquirer_id")["deal_type"].agg(_mode).rename("preferred_deal_type")
    agg = agg.join(preferred)

    # Lift acquirer attributes for context.
    result = agg.reset_index().merge(
        stg_acquirers[["acquirer_id", "acquirer_name", "acquirer_type", "primary_sector_focus"]],
        on="acquirer_id",
        how="left",
    )
    return dg.Output(result, metadata=frame_metadata(result))


# ---------------------------------------------------------------------------
# sector_trend_summary — one row per (sector, year)
# ---------------------------------------------------------------------------
@dg.asset(
    key=dg.AssetKey([MODEL_SCHEMA, "sector_trend_summary"]),
    group_name=MODEL_GROUP,
    ins={
        "stg_transactions": _STG_TXN,
        "stg_targets": _STG_TGT,
        "stg_sector_multiples": _STG_SEC,
    },
    io_manager_key="io_manager",
    description="Per-(sector, year) rollup comparing observed deals vs sector "
    "benchmark multiples.",
    compute_kind="pandas",
)
def sector_trend_summary(
    stg_transactions: pd.DataFrame,
    stg_targets: pd.DataFrame,
    stg_sector_multiples: pd.DataFrame,
) -> dg.Output[pd.DataFrame]:
    txn = stg_transactions.merge(
        stg_targets[["target_id", "sector"]], on="target_id", how="left"
    )

    observed = txn.groupby(["sector", "deal_year"]).agg(
        deals_observed=("transaction_id", "count"),
        volume_mm=("deal_size_mm", "sum"),
        median_ev_ebitda_paid=("ev_ebitda_multiple", "median"),
        median_ev_revenue_paid=("ev_revenue_multiple", "median"),
    ).reset_index().rename(columns={"deal_year": "fiscal_year"})

    # Collapse sector_multiples to a per-(sector, year) median so it can
    # be compared directly to the per-year deal aggregates.
    benchmark = (
        stg_sector_multiples.groupby(["sector", "fiscal_year"])
        .agg(
            sector_benchmark_median_ev_ebitda=("median_ev_ebitda", "median"),
            sector_benchmark_median_ev_revenue=("median_ev_revenue", "median"),
        )
        .reset_index()
    )
    merged = observed.merge(benchmark, on=["sector", "fiscal_year"], how="left")

    merged["ev_ebitda_gap_pct"] = pct_vs_benchmark(
        merged["median_ev_ebitda_paid"], merged["sector_benchmark_median_ev_ebitda"]
    )
    merged["ev_revenue_gap_pct"] = pct_vs_benchmark(
        merged["median_ev_revenue_paid"], merged["sector_benchmark_median_ev_revenue"]
    )

    return dg.Output(merged, metadata=frame_metadata(merged))
