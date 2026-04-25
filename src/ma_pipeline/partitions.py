"""
Partition definitions. Only the fct_transactions asset is partitioned —
dimension tables are small and cheap to rebuild in full.
"""

import dagster as dg

from ma_pipeline.constants import PARTITION_YEARS

# Static (not dynamic) partitions — the deal_year domain is bounded by the
# data contract. Adding a year means extending PARTITION_YEARS, which is
# cheaper to reason about than a DynamicPartitionsDefinition.
deal_year_partitions = dg.StaticPartitionsDefinition(PARTITION_YEARS)
