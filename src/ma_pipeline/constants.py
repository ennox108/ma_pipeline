"""
Pipeline-wide constants. Centralized so thresholds, partition boundaries,
and schema names live in one place instead of being hardcoded across assets.
"""

from pathlib import Path

# Project layout — resolved relative to this file so paths work regardless
# of where dagster is launched from.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"

# DuckDB schemas, one per pipeline layer. Keeping them separate makes the
# layer boundary visible in the warehouse itself, not just in code.
RAW_SCHEMA = "raw"
STAGE_SCHEMA = "stage"
QUARANTINE_SCHEMA = "quarantine"
MODEL_SCHEMA = "model"

# Partition range. The assessment dataset covers 2015–2024; we extend one
# year forward so a sensor picking up next year's file doesn't need a code
# change. Static (not dynamic) because the range is bounded and known.
PARTITION_YEARS = [str(y) for y in range(2015, 2026)]

# Deal-size tier thresholds ($MM). Boundaries chosen to match common IB
# deal-size conventions; adjust here rather than inside the model asset.
DEAL_SIZE_TIERS = [
    (0, 100, "Small"),
    (100, 1_000, "Mid-Market"),
    (1_000, 10_000, "Large"),
    (10_000, float("inf"), "Mega"),
]

# Range guards for stage-layer sanity checks. These are "smells", not hard
# rejects — values outside these bounds are flagged, not dropped.
EV_EBITDA_SANE_RANGE = (0.0, 50.0)
EV_REVENUE_SANE_RANGE = (0.0, 20.0)
EBITDA_MARGIN_SANE_RANGE = (-100.0, 100.0)
DEAL_SIZE_SANE_RANGE = (0.0, 500_000.0)
