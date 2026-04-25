"""
Generic cleansing helpers shared across stage assets. Centralized so
"what does 'clean' mean" has one definition, not five copies.
"""

from __future__ import annotations

import pandas as pd


def trim_strings(df: pd.DataFrame, columns: list[str] | None = None) -> pd.DataFrame:
    """Strip leading/trailing whitespace from string columns. Why: prevents
    'Healthcare Services' and 'Healthcare Services ' from being treated as
    different sectors during joins."""
    df = df.copy()
    cols = columns if columns is not None else df.select_dtypes(include="object").columns
    for col in cols:
        if col in df.columns:
            df[col] = df[col].astype("string").str.strip()
    return df


def parse_dates(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Parse ISO date columns to datetime64[ns]. errors='coerce' turns
    unparseable values into NaT so downstream null checks catch them."""
    df = df.copy()
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    return df


def to_numeric(df: pd.DataFrame, columns: list[str], *, dtype: str = "Float64") -> pd.DataFrame:
    """Cast columns to a numeric dtype. Using pandas' nullable dtypes
    (Int64/Float64) so NULL is preserved instead of coerced to NaN-on-float
    or 0-on-int."""
    df = df.copy()
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype(dtype)
    return df


def split_quarantine(
    df: pd.DataFrame, mask_bad: pd.Series, reason: str
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Partition a frame into (clean, quarantined). Quarantined rows get
    a _quarantine_reason column so downstream inspection knows *why* the
    row was rejected, not just that it was."""
    bad = df.loc[mask_bad].copy()
    bad["_quarantine_reason"] = reason
    good = df.loc[~mask_bad].copy()
    return good, bad
