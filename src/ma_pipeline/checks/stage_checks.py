"""
Stage-layer asset checks.

- ERROR (blocking): PK uniqueness, FK integrity, and date logic.

All checks run SQL against the DuckDB warehouse via the shared resource.
"""

from __future__ import annotations

import dagster as dg
from dagster_duckdb import DuckDBResource

from ma_pipeline.constants import STAGE_SCHEMA


def _unique_check(asset_key: dg.AssetKey, table: str, column: str) -> dg.AssetChecksDefinition:
    """Blocking uniqueness check on a single column."""

    @dg.asset_check(
        asset=asset_key,
        name=f"{column}_is_unique",
        blocking=True,
        description=f"{STAGE_SCHEMA}.{table}.{column} must be unique.",
    )
    def _check(duckdb: DuckDBResource):
        with duckdb.get_connection() as conn:
            n = conn.execute(
                f"SELECT COUNT(*) FROM (SELECT {column} FROM {STAGE_SCHEMA}.{table} "
                f"GROUP BY {column} HAVING COUNT(*) > 1)"
            ).fetchone()[0]
        return dg.AssetCheckResult(
            passed=n == 0,
            metadata={"duplicate_key_count": int(n)},
            description=f"{n} duplicate value(s) found" if n else "all unique",
        )

    return _check


def _fk_check(
    asset_key: dg.AssetKey, child_table: str, child_col: str, parent_table: str, parent_col: str
) -> dg.AssetChecksDefinition:
    """Blocking referential-integrity check: every child_col must exist
    in parent_table.parent_col."""

    @dg.asset_check(
        asset=asset_key,
        name=f"{child_col}_fk_valid",
        blocking=True,
        description=(
            f"{STAGE_SCHEMA}.{child_table}.{child_col} must reference "
            f"{STAGE_SCHEMA}.{parent_table}.{parent_col}."
        ),
    )
    def _check(duckdb: DuckDBResource):
        with duckdb.get_connection() as conn:
            n = conn.execute(
                f"SELECT COUNT(*) FROM {STAGE_SCHEMA}.{child_table} c "
                f"LEFT JOIN {STAGE_SCHEMA}.{parent_table} p ON c.{child_col} = p.{parent_col} "
                f"WHERE c.{child_col} IS NOT NULL AND p.{parent_col} IS NULL"
            ).fetchone()[0]
        return dg.AssetCheckResult(
            passed=n == 0,
            metadata={"orphan_count": int(n)},
            description=f"{n} orphan reference(s)" if n else "all FKs resolve",
        )

    return _check

# Check instances.
# ---------------------------------------------------------------------------
_acq_key = dg.AssetKey([STAGE_SCHEMA, "acquirers"])
_tgt_key = dg.AssetKey([STAGE_SCHEMA, "targets"])
_txn_key = dg.AssetKey([STAGE_SCHEMA, "transactions"])
_fin_key = dg.AssetKey([STAGE_SCHEMA, "acquirer_financials"])

all_stage_checks: list[dg.AssetChecksDefinition] = [
    # Primary keys
    _unique_check(_acq_key, "acquirers", "acquirer_id"),
    _unique_check(_tgt_key, "targets", "target_id"),
    _unique_check(_txn_key, "transactions", "transaction_id"),
    # Foreign keys
    _fk_check(_txn_key, "transactions", "target_id", "targets", "target_id"),
    _fk_check(_txn_key, "transactions", "acquirer_id", "acquirers", "acquirer_id"),
    _fk_check(_fin_key, "acquirer_financials", "acquirer_id", "acquirers", "acquirer_id"),
]


# Date-logic check: close_date must be >= announce_date when both are present.
@dg.asset_check(
    asset=_txn_key,
    name="close_date_on_or_after_announce",
    blocking=True,
    description="transactions.close_date must be on or after announce_date.",
)
def close_after_announce(duckdb: DuckDBResource):
    with duckdb.get_connection() as conn:
        n = conn.execute(
            f"SELECT COUNT(*) FROM {STAGE_SCHEMA}.transactions "
            f"WHERE close_date IS NOT NULL AND announce_date IS NOT NULL "
            f"AND close_date < announce_date"
        ).fetchone()[0]
    return dg.AssetCheckResult(
        passed=n == 0,
        metadata={"invalid_row_count": int(n)},
        description=f"{n} row(s) with close before announce" if n else "dates consistent",
    )


# Outcome-vs-close_date contract: Closed deals must have close_date;
# non-Closed deals must NOT have close_date. Both directions matter.
@dg.asset_check(
    asset=_txn_key,
    name="outcome_close_date_consistency",
    blocking=True,
    description="Closed outcome iff close_date is set.",
)
def outcome_close_consistency(duckdb: DuckDBResource):
    with duckdb.get_connection() as conn:
        bad = conn.execute(
            f"SELECT COUNT(*) FROM {STAGE_SCHEMA}.transactions "
            f"WHERE (outcome = 'Closed' AND close_date IS NULL) "
            f"OR (outcome <> 'Closed' AND close_date IS NOT NULL)"
        ).fetchone()[0]
    return dg.AssetCheckResult(
        passed=bad == 0,
        metadata={"inconsistent_row_count": int(bad)},
        description=(
            f"{bad} row(s) violate Closed↔close_date contract" if bad else "contract holds"
        ),
    )


# Financial sponsor null-financials check: financial sponsors should have
# NULL revenue and employee_count — they don't file public financials.
@dg.asset_check(
    asset=dg.AssetKey([STAGE_SCHEMA, "acquirers"]),
    name="financial_sponsors_have_null_financials",
    blocking=False,
    description="Financial sponsors should have NULL annual_revenue_mm and employee_count.",
)
def sponsor_nulls(duckdb: DuckDBResource):
    with duckdb.get_connection() as conn:
        n = conn.execute(
            f"SELECT COUNT(*) FROM {STAGE_SCHEMA}.acquirers "
            f"WHERE acquirer_type = 'Financial Sponsor' "
            f"AND (annual_revenue_mm IS NOT NULL OR employee_count IS NOT NULL)"
        ).fetchone()[0]
    return dg.AssetCheckResult(
        passed=n == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"sponsor_with_financials_count": int(n)},
        description=(
            f"{n} financial sponsor(s) have non-null financials — "
            f"nulled in staging but flagged here for audit"
            if n else "all sponsors correctly null"
        ),
    )


all_stage_checks.extend([close_after_announce, outcome_close_consistency, sponsor_nulls])
