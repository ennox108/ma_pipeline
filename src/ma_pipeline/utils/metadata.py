"""
Helpers for attaching metadata to MaterializeResult. Keeping this
centralized means every asset surfaces the same observability signals
(row count, null %, sample rows) in the Dagster UI.
"""

from __future__ import annotations

import pandas as pd
from dagster import MetadataValue


def frame_metadata(df: pd.DataFrame, *, preview_rows: int = 5) -> dict:
    """Standard per-asset metadata pack.

    - num_rows: sanity check for empty upstream data
    - num_columns: catches accidental schema drift
    - null_pct_by_column: cheap data-quality signal the UI renders as a table
    - preview: first N rows as markdown, for spot-checking transformations
    """
    null_pct = (df.isna().mean() * 100).round(2).to_dict()
    return {
        "num_rows": len(df),
        "num_columns": len(df.columns),
        "null_pct_by_column": MetadataValue.json(null_pct),
        "preview": MetadataValue.md(df.head(preview_rows).to_markdown(index=False)),
    }
