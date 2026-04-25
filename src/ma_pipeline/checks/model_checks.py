"""
Model-layer asset checks. Guarantee the grain and completeness of the
analytical tables so downstream consumers don't need to re-verify.
"""

from __future__ import annotations

import dagster as dg
from dagster_duckdb import DuckDBResource

from ma_pipeline.constants import MODEL_SCHEMA


_FCT_KEY = dg.AssetKey([MODEL_SCHEMA, "fct_transactions"])
_DIM_KEY = dg.AssetKey([MODEL_SCHEMA, "dim_acquirer_activity"])


@dg.asset_check(
    asset=_FCT_KEY,
    name="fct_grain_one_row_per_transaction",
    blocking=True,
    description="fct_transactions must have one row per transaction_id across all partitions.",
)
def fct_grain(duckdb: DuckDBResource):
    with duckdb.get_connection() as conn:
        n = conn.execute(
            f"SELECT COUNT(*) FROM (SELECT transaction_id FROM {MODEL_SCHEMA}.fct_transactions "
            f"GROUP BY transaction_id HAVING COUNT(*) > 1)"
        ).fetchone()[0]
    return dg.AssetCheckResult(
        passed=n == 0,
        metadata={"duplicate_transaction_count": int(n)},
        description=f"{n} transaction_id(s) with >1 row" if n else "grain holds",
    )


@dg.asset_check(
    asset=_FCT_KEY,
    name="fct_deal_size_tier_coverage",
    blocking=False,
    description="Every non-null deal_size_mm should have a tier assigned.",
)
def fct_tier_coverage(duckdb: DuckDBResource):
    with duckdb.get_connection() as conn:
        n = conn.execute(
            f"SELECT COUNT(*) FROM {MODEL_SCHEMA}.fct_transactions "
            f"WHERE deal_size_mm IS NOT NULL AND deal_size_tier IS NULL"
        ).fetchone()[0]
    return dg.AssetCheckResult(
        passed=n == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"untiered_row_count": int(n)},
        description=f"{n} row(s) with deal_size but no tier" if n else "all tiered",
    )


@dg.asset_check(
    asset=_DIM_KEY,
    name="dim_acquirer_activity_one_row_per_acquirer",
    blocking=True,
    description="dim_acquirer_activity must have one row per acquirer_id.",
)
def dim_grain(duckdb: DuckDBResource):
    with duckdb.get_connection() as conn:
        n = conn.execute(
            f"SELECT COUNT(*) FROM (SELECT acquirer_id FROM {MODEL_SCHEMA}.dim_acquirer_activity "
            f"GROUP BY acquirer_id HAVING COUNT(*) > 1)"
        ).fetchone()[0]
    return dg.AssetCheckResult(
        passed=n == 0,
        metadata={"duplicate_acquirer_count": int(n)},
        description=f"{n} acquirer_id(s) appear more than once" if n else "grain holds",
    )


all_model_checks = [fct_grain, fct_tier_coverage, dim_grain]
