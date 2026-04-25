"""
Stage layer: typed, cleansed, validated. Each stage asset consumes its
raw counterpart (loaded by the DuckDB IO manager as a DataFrame) and
emits a clean, typed DataFrame.

Rows that fail validation are routed to a sibling quarantine_* asset
rather than dropped silently. Why: bad rows are data too — keeping them
lets us measure DQ drift and hand them back to upstream owners with a
reason for rejection.
"""

from __future__ import annotations

import dagster as dg
import pandas as pd

from ma_pipeline.constants import QUARANTINE_SCHEMA, RAW_SCHEMA, STAGE_SCHEMA
import os

from ma_pipeline.utils.cleansing import parse_dates, split_quarantine, to_numeric, trim_strings
from ma_pipeline.utils.metadata import frame_metadata

STAGE_GROUP = "stage"
QUARANTINE_GROUP = "quarantine"

# Every stage asset consumes its raw twin. Declaring the AssetIn keys
# once at module scope keeps the @asset decorators terse.
_RAW_ACQUIRERS = dg.AssetIn(key=dg.AssetKey([RAW_SCHEMA, "acquirers"]))
_RAW_TARGETS = dg.AssetIn(key=dg.AssetKey([RAW_SCHEMA, "targets"]))
_RAW_TRANSACTIONS = dg.AssetIn(key=dg.AssetKey([RAW_SCHEMA, "transactions"]))
_RAW_FINANCIALS = dg.AssetIn(key=dg.AssetKey([RAW_SCHEMA, "acquirer_financials"]))
_RAW_SECTOR_MULT = dg.AssetIn(key=dg.AssetKey([RAW_SCHEMA, "sector_multiples"]))
_STG_TARGETS_IN = dg.AssetIn(key=dg.AssetKey([STAGE_SCHEMA, "targets"]))


@dg.asset(
    key=dg.AssetKey([STAGE_SCHEMA, "acquirers"]),
    group_name=STAGE_GROUP,
    ins={"raw_acquirers": _RAW_ACQUIRERS},
    io_manager_key="io_manager",
    description="Typed & cleansed acquirers. Financial sponsors keep NULL financials by design.",
    compute_kind="pandas",
)
def stg_acquirers(raw_acquirers: pd.DataFrame) -> dg.Output[pd.DataFrame]:
    df = trim_strings(raw_acquirers)
    df = parse_dates(df, ["founded_date"])
    df = to_numeric(df, ["employee_count"], dtype="Int64")
    df = to_numeric(df, ["annual_revenue_mm"], dtype="Float64")
    # Optional: fetch live revenue from Yahoo Finance for known public sponsors.
    # Opt in by setting ENRICH_SPONSOR_REVENUE=1. Off by default because
    # sponsors are expected to have NULL financials (enforced by the
    # financial_sponsors_have_null_financials check).
    if os.getenv("ENRICH_SPONSOR_REVENUE") == "1":
        from ma_pipeline.utils.enrichment import fill_public_revenue  # noqa: PLC0415
        df = fill_public_revenue(df)
    return dg.Output(df, metadata=frame_metadata(df))


@dg.asset(
    key=dg.AssetKey([STAGE_SCHEMA, "targets"]),
    group_name=STAGE_GROUP,
    ins={"raw_targets": _RAW_TARGETS},
    io_manager_key="io_manager",
    description="Typed & cleansed targets.",
    compute_kind="pandas",
)
def stg_targets(raw_targets: pd.DataFrame) -> dg.Output[pd.DataFrame]:
    df = trim_strings(raw_targets)
    df = parse_dates(df, ["founded_date"])
    df = to_numeric(df, ["employee_count"], dtype="Int64")
    df = to_numeric(
        df, ["ltm_revenue_mm", "ebitda_margin_pct", "revenue_growth_pct"], dtype="Float64"
    )
    return dg.Output(df, metadata=frame_metadata(df))


# Reason string is centralized so checks / quarantine consumers can match on it.
TXN_QUARANTINE_REASON = "target_founded_after_announce"


@dg.multi_asset(
    group_name=STAGE_GROUP,
    ins={
        "raw_transactions": _RAW_TRANSACTIONS,
        "stg_targets": _STG_TARGETS_IN,
    },
    outs={
        "stg_transactions_out": dg.AssetOut(
            key=dg.AssetKey([STAGE_SCHEMA, "transactions"]),
            io_manager_key="io_manager",
            description="Typed & cleansed transactions. Temporal-impossible rows go to quarantine.",
        ),
        "quarantine_transactions_out": dg.AssetOut(
            key=dg.AssetKey([QUARANTINE_SCHEMA, "transactions"]),
            io_manager_key="io_manager",
            description="Transactions rejected by stage validation (target founded after announce).",
        ),
    },
    compute_kind="pandas",
)
def stg_transactions(raw_transactions: pd.DataFrame, stg_targets: pd.DataFrame):
    """Clean + validate + quarantine.

    Quarantine rule: target.founded_date > announce_date. The target
    didn't exist when the deal was announced, so the row is impossible.
    Profile found 9 such rows in the provided data.
    """
    df = trim_strings(raw_transactions)
    df = parse_dates(df, ["announce_date", "close_date"])
    df = to_numeric(df, ["deal_year", "num_bidders", "days_to_close"], dtype="Int64")
    df = to_numeric(
        df,
        ["deal_size_mm", "ev_ebitda_multiple", "ev_revenue_multiple", "synergy_pct_of_deal"],
        dtype="Float64",
    )

    founded = stg_targets.set_index("target_id")["founded_date"]
    df = df.join(founded.rename("_target_founded"), on="target_id")
    bad_mask = (
        df["_target_founded"].notna()
        & df["announce_date"].notna()
        & (df["_target_founded"] > df["announce_date"])
    )
    clean, quarantined = split_quarantine(df, bad_mask, TXN_QUARANTINE_REASON)
    clean = clean.drop(columns="_target_founded")
    quarantined = quarantined.drop(columns="_target_founded")

    yield dg.Output(
        clean,
        output_name="stg_transactions_out",
        metadata={**frame_metadata(clean), "quarantined_count": len(quarantined)},
    )
    yield dg.Output(
        quarantined,
        output_name="quarantine_transactions_out",
        metadata=frame_metadata(quarantined) if len(quarantined) else {"num_rows": 0},
    )


@dg.asset(
    key=dg.AssetKey([STAGE_SCHEMA, "acquirer_financials"]),
    group_name=STAGE_GROUP,
    ins={"raw_acquirer_financials": _RAW_FINANCIALS},
    io_manager_key="io_manager",
    description="Typed & cleansed annual financials (strategic acquirers only).",
    compute_kind="pandas",
)
def stg_acquirer_financials(raw_acquirer_financials: pd.DataFrame) -> dg.Output[pd.DataFrame]:
    df = trim_strings(raw_acquirer_financials)
    df = to_numeric(df, ["fiscal_year", "employee_count"], dtype="Int64")
    df = to_numeric(
        df,
        [
            "revenue_mm",
            "ebitda_mm",
            "ebitda_margin_pct",
            "net_debt_mm",
            "cash_on_hand_mm",
            "total_assets_mm",
            "market_cap_mm",
        ],
        dtype="Float64",
    )
    return dg.Output(df, metadata=frame_metadata(df))


@dg.asset(
    key=dg.AssetKey([STAGE_SCHEMA, "sector_multiples"]),
    group_name=STAGE_GROUP,
    ins={"raw_sector_multiples": _RAW_SECTOR_MULT},
    io_manager_key="io_manager",
    description="Typed & cleansed quarterly sector benchmark multiples.",
    compute_kind="pandas",
)
def stg_sector_multiples(raw_sector_multiples: pd.DataFrame) -> dg.Output[pd.DataFrame]:
    df = trim_strings(raw_sector_multiples)
    df = to_numeric(df, ["fiscal_year", "deal_count"], dtype="Int64")
    df = to_numeric(
        df,
        [
            "median_ev_ebitda",
            "p25_ev_ebitda",
            "p75_ev_ebitda",
            "median_ev_revenue",
            "p25_ev_revenue",
            "p75_ev_revenue",
        ],
        dtype="Float64",
    )
    return dg.Output(df, metadata=frame_metadata(df))
