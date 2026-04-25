"""
Pure-function enrichment helpers used by model-layer assets. Kept
separate from assets so they can be unit-tested without Dagster context.
"""

from __future__ import annotations

import pandas as pd

from ma_pipeline.constants import DEAL_SIZE_TIERS

# Tickers whose annual_revenue_mm should be fetched from Yahoo Finance.
# Only publicly traded acquirers with missing revenue belong here.
_PUBLIC_ACQUIRER_TICKERS: dict[str, str] = {
    "ACQ-021": "KKR",
    "ACQ-022": "BX",
    "ACQ-023": "TPG",
}


def fill_public_revenue(df: pd.DataFrame) -> pd.DataFrame:
    """Fetch total revenue (TTM) from Yahoo Finance for known public acquirers
    that have a NULL annual_revenue_mm, and back-fill the column in $MM.

    Rows not in _PUBLIC_ACQUIRER_TICKERS are left untouched. If a fetch fails
    (network error, ticker delisted, etc.) the row stays NULL rather than
    raising — this keeps the pipeline runnable offline."""
    import yfinance as yf  # deferred so the rest of the module works without it

    for acquirer_id, ticker in _PUBLIC_ACQUIRER_TICKERS.items():
        mask = (df["acquirer_id"] == acquirer_id) & df["annual_revenue_mm"].isna()
        if not mask.any():
            continue
        try:
            info = yf.Ticker(ticker).info
            revenue = info.get("totalRevenue")
            if revenue is not None:
                df.loc[mask, "annual_revenue_mm"] = round(revenue / 1_000_000, -2)
        except Exception:
            pass  # stay NULL, pipeline continues

    return df


def tier_deal_size(series: pd.Series) -> pd.Series:
    """Bucket deal sizes into Small / Mid-Market / Large / Mega. Returns
    pd.NA for missing inputs so downstream can distinguish "unknown"
    from "tier-is-small"."""
    def _tier(v):
        if pd.isna(v):
            return pd.NA
        for lo, hi, label in DEAL_SIZE_TIERS:
            if lo <= v < hi:
                return label
        return pd.NA
    return series.map(_tier).astype("string")


def pct_vs_benchmark(actual: pd.Series, benchmark: pd.Series) -> pd.Series:
    """(actual - benchmark) / benchmark * 100, safe on zero/NaN benchmark.
    Positive = premium paid; negative = discount. NaN propagates."""
    result = (actual - benchmark) / benchmark * 100
    # Replace infinities from zero-benchmark rows with NaN; the answer is
    # genuinely undefined, not "infinitely large premium."
    return result.replace([float("inf"), float("-inf")], pd.NA).astype("Float64")
