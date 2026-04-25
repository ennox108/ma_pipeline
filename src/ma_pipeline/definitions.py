"""
Top-level Dagster Definitions. Single wiring point for assets, checks,
resources, jobs, schedules, and sensors. Thin by design — it should
read like a table of contents, not business logic.
"""

import dagster as dg

from ma_pipeline.assets import ingest, model, stage
from ma_pipeline.checks.model_checks import all_model_checks
from ma_pipeline.checks.stage_checks import all_stage_checks
from ma_pipeline.jobs import refresh_fct_job, refresh_non_partitioned_job
from ma_pipeline.resources import build_resources
from ma_pipeline.schedules import daily_current_year_fct_schedule, daily_non_partitioned_schedule
from ma_pipeline.notifications import email_on_run_success
from ma_pipeline.sensors import incoming_csv_sensor

_assets = dg.load_assets_from_modules([ingest, stage, model])

defs = dg.Definitions(
    assets=_assets,
    asset_checks=[*all_stage_checks, *all_model_checks],
    jobs=[refresh_non_partitioned_job, refresh_fct_job],
    schedules=[daily_non_partitioned_schedule, daily_current_year_fct_schedule],
    sensors=[incoming_csv_sensor, email_on_run_success],
    resources=build_resources(),
)
