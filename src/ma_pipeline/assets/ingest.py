"""
Ingest layer: read each source CSV verbatim into the raw schema.

No type casting, no renaming, no row filtering. The raw layer is a
faithful copy of what arrived from upstream, so we can always replay
stage/model transformations without touching the source files.

All columns are read as strings. Parsing is the stage layer's job —
keeping raw untyped means a malformed date never blocks ingest.
"""

from __future__ import annotations

from pathlib import Path

import dagster as dg
import pandas as pd

from ma_pipeline.constants import DATA_DIR, RAW_SCHEMA
from ma_pipeline.utils.metadata import frame_metadata

INGEST_GROUP = "ingest"


def _read_raw(filename: str) -> pd.DataFrame:
    """Read a CSV as all-string. dtype=str preserves source formatting
    (leading zeros, mixed casing, pipe-delimited tags) for downstream
    inspection. low_memory=False avoids chunked type inference."""
    path = Path(DATA_DIR) / filename
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""], low_memory=False)


def _ingest_asset(name: str, filename: str) -> dg.AssetsDefinition:
    """Factory: one raw_* asset per source file. Using a factory keeps the
    five assets consistent; any change to ingest semantics is made once."""

    @dg.asset(
        name=name,
        key_prefix=[RAW_SCHEMA],
        group_name=INGEST_GROUP,
        io_manager_key="io_manager",
        description=f"Verbatim copy of {filename} — no transforms.",
        compute_kind="pandas",
    )
    def _asset() -> dg.Output[pd.DataFrame]:
        df = _read_raw(filename)
        return dg.Output(df, metadata=frame_metadata(df))

    return _asset


raw_acquirers = _ingest_asset("acquirers", "acquirers.csv")
raw_targets = _ingest_asset("targets", "targets.csv")
raw_transactions = _ingest_asset("transactions", "transactions.csv")
raw_acquirer_financials = _ingest_asset("acquirer_financials", "acquirer_financials.csv")
raw_sector_multiples = _ingest_asset("sector_multiples", "sector_multiples.csv")
