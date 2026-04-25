"""
File sensor: watches the incoming directory for new CSV drops and
triggers the non-partitioned refresh job when one appears.

Cursor design: we persist the max mtime seen. A file is "new" if its
mtime exceeds the cursor. This handles re-landed files (same name,
newer content) correctly, which a name-only cursor would miss.
"""

import os
from pathlib import Path

import dagster as dg

from ma_pipeline.constants import PROJECT_ROOT
from ma_pipeline.jobs import refresh_non_partitioned_job


@dg.sensor(
    job=refresh_non_partitioned_job,
    minimum_interval_seconds=3600,
    description="Polls data/incoming for new CSV files; triggers a refresh when found.",
)
def incoming_csv_sensor(context: dg.SensorEvaluationContext):
    incoming_rel = os.getenv("INCOMING_DIR", "data/incoming")
    incoming_dir = Path(incoming_rel)
    if not incoming_dir.is_absolute():
        incoming_dir = PROJECT_ROOT / incoming_rel

    if not incoming_dir.exists():
        return dg.SkipReason(f"Incoming directory does not exist: {incoming_dir}")

    csvs = sorted(incoming_dir.glob("*.csv"))
    if not csvs:
        return dg.SkipReason(f"No CSV files in {incoming_dir}")

    # Cursor holds the max mtime we've processed, as a float string.
    last_seen = float(context.cursor) if context.cursor else 0.0
    new_files = [p for p in csvs if p.stat().st_mtime > last_seen]

    if not new_files:
        return dg.SkipReason(f"No new CSVs since cursor {last_seen}")

    latest_mtime = max(p.stat().st_mtime for p in new_files)
    context.update_cursor(str(latest_mtime))

    # One run per batch, not per file — the refresh job is idempotent
    # and reprocessing the set is cheap. run_key dedupes against the
    # cursor value so an accidental duplicate tick is a no-op.
    file_list = ",".join(p.name for p in new_files)
    return dg.RunRequest(
        run_key=f"incoming-{latest_mtime}",
        tags={"incoming_files": file_list},
    )
