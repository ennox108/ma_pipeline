"""
Environment-aware resource factory. The Definitions object calls
build_resources() once at load time; the returned dict is env-specific.

Why a factory and not two Definitions objects: the asset graph is identical
across environments — only the *storage* differs. A single graph with
swapped resources keeps the contract simple.
"""

import os

from dagster import ConfigurableResource, EnvVar
from dagster_duckdb import DuckDBResource
from dagster_duckdb_pandas import DuckDBPandasIOManager

from ma_pipeline.constants import PROJECT_ROOT


class ProductionWarehouseStub(ConfigurableResource):
    """Placeholder for a real warehouse (Snowflake/BigQuery/Databricks).

    Raises loudly on use. Security default: the pipeline refuses to run
    against prod until someone wires a real implementation, rather than
    silently falling back to DuckDB.
    """

    connection_string: str = ""

    def get_connection(self):
        raise NotImplementedError(
            "Production warehouse not implemented. Set DAGSTER_ENV=dev to use "
            "the local DuckDB backend, or implement ProductionWarehouseStub."
        )


def _resolve_duckdb_path() -> str:
    """DUCKDB_PATH may be relative — resolve against project root so the
    file location doesn't depend on where `dagster dev` was launched."""
    raw = os.getenv("DUCKDB_PATH", "warehouse.duckdb")
    return raw if os.path.isabs(raw) else str(PROJECT_ROOT / raw)


def build_resources() -> dict:
    env = os.getenv("DAGSTER_ENV", "dev").lower()

    if env == "prod":
        return {
            "warehouse": ProductionWarehouseStub(
                connection_string=EnvVar("PROD_WAREHOUSE_CONN").get_value("")
            ),
            # No IO manager wired — prod is a stub.
        }

    # Dev: DuckDB for both the IO manager (asset materialization) and the
    # raw SQL resource (asset checks). Two handles, one file — DuckDB
    # serializes concurrent access. No default schema here: key_prefix on
    # each asset drives schema routing (raw / stage / quarantine / model).
    db_path = _resolve_duckdb_path()
    return {
        "io_manager": DuckDBPandasIOManager(database=db_path),
        "duckdb": DuckDBResource(database=db_path),
    }
