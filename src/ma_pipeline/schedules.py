"""
Schedules. One daily schedule drives the non-partitioned refresh.
A partitioned schedule drives the current-year partition of fct_transactions.
"""

from datetime import datetime, timezone

import dagster as dg

from ma_pipeline.jobs import refresh_fct_job, refresh_non_partitioned_job


daily_non_partitioned_schedule = dg.ScheduleDefinition(
    name="daily_non_partitioned_refresh",
    job=refresh_non_partitioned_job,
    cron_schedule="0 6 * * *",  # 06:00 UTC daily — before US market open
    execution_timezone="UTC",
    description="Daily rebuild of raw/stage/quarantine and the non-partitioned model tables.",
)


@dg.schedule(
    job=refresh_fct_job,
    cron_schedule="0 7 * * *",  # 07:00 UTC — after the non-partitioned run
    execution_timezone="UTC",
    description="Daily refresh of fct_transactions for the current deal year.",
)
def daily_current_year_fct_schedule(context: dg.ScheduleEvaluationContext):
    year = str(datetime.now(timezone.utc).year)
    return dg.RunRequest(run_key=f"fct-{year}-{context.scheduled_execution_time.date()}",
                         partition_key=year)
