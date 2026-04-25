"""
Job definitions. Jobs select which subset of the graph a schedule or
sensor should run.
"""

import dagster as dg

from ma_pipeline.constants import MODEL_SCHEMA, QUARANTINE_SCHEMA, RAW_SCHEMA, STAGE_SCHEMA

# Full pipeline for non-partitioned assets (raw + stage + quarantine +
# the two unpartitioned model tables). The schedule below runs this
# daily. fct_transactions is deliberately excluded — schedules on
# partitioned jobs are a separate construct.
refresh_non_partitioned_job = dg.define_asset_job(
    name="refresh_non_partitioned",
    selection=(
        dg.AssetSelection.key_prefixes([RAW_SCHEMA])
        | dg.AssetSelection.key_prefixes([STAGE_SCHEMA])
        | dg.AssetSelection.key_prefixes([QUARANTINE_SCHEMA])
        | dg.AssetSelection.keys(
            dg.AssetKey([MODEL_SCHEMA, "dim_acquirer_activity"]),
            dg.AssetKey([MODEL_SCHEMA, "sector_trend_summary"]),
        )
    ),
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 5}),
    op_retry_policy=dg.RetryPolicy(max_retries=2, delay=30),
    description="Rebuild raw + stage + quarantine + non-partitioned model tables.",
)

# Partitioned job over fct_transactions — the schedule picks the
# current-year partition.
refresh_fct_job = dg.define_asset_job(
    name="refresh_fct_transactions",
    selection=dg.AssetSelection.keys(dg.AssetKey([MODEL_SCHEMA, "fct_transactions"])),
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 5}),
    op_retry_policy=dg.RetryPolicy(max_retries=2, delay=30),
    description="Rebuild one year partition of fct_transactions.",
)
