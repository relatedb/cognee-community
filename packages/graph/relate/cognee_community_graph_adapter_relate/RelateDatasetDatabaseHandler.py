"""Per-dataset isolation handler for the embedded Relate graph adapter."""

from __future__ import annotations

import re
import shutil
from collections.abc import Mapping
from pathlib import Path
from uuid import UUID

from cognee.infrastructure.databases.dataset_database_handler import (
    DatasetDatabaseHandlerInterface,
)
from cognee.infrastructure.databases.graph.config import get_graph_config
from cognee.infrastructure.databases.graph.get_graph_engine import graph_engine_cache
from cognee.modules.users.models import DatasetDatabase, User

from .relate_adapter import RelateAdapter, _default_storage_dir, _strip_url_scheme

RELATE_DATASET_DATABASE_HANDLER = "relate"
RELATE_DATASET_DATABASE_PREFIX = "cognee_"
RELATE_DATABASE_NAME_PATTERN = re.compile(rf"^{RELATE_DATASET_DATABASE_PREFIX}[0-9a-f]{{32}}$")


class RelateDatasetDatabaseHandler(DatasetDatabaseHandlerInterface):
    """One embedded Relate store per Cognee dataset."""

    @classmethod
    async def create_dataset(cls, dataset_id: UUID | None, user: User | None) -> dict:
        graph_config = get_graph_config()
        if graph_config.graph_database_provider != "relate":
            raise ValueError(
                "RelateDatasetDatabaseHandler can only be used with the relate "
                "graph database provider."
            )

        database_name = cls._database_name_for_dataset(dataset_id)
        store_path = cls._dataset_store_path(graph_config, database_name)

        adapter = RelateAdapter(graph_database_url=store_path, database_name=database_name)
        try:
            await adapter.initialize()
        finally:
            await adapter.close()

        return {
            "graph_database_provider": "relate",
            "graph_database_url": store_path,
            "graph_database_name": database_name,
            "graph_database_key": "",
            "graph_dataset_database_handler": RELATE_DATASET_DATABASE_HANDLER,
            "graph_database_connection_info": {},
        }

    @classmethod
    async def resolve_dataset_connection_info(
        cls, dataset_database: DatasetDatabase
    ) -> DatasetDatabase:
        """Ensure connection info dict exists; embedded Relate stores require no credentials."""
        if dataset_database.graph_database_connection_info is None:
            dataset_database.graph_database_connection_info = {}
        return dataset_database

    @classmethod
    async def delete_dataset(cls, dataset_database: DatasetDatabase | Mapping) -> None:
        """Evict any open store handle from Cognee's engine cache and remove the store."""
        database_name = cls._row_field(dataset_database, "graph_database_name")
        cls._validate_database_name(database_name)

        await graph_engine_cache.aevict_for_database(database_name)

        raw_url = cls._row_field(dataset_database, "graph_database_url")
        if raw_url:
            cleaned = _strip_url_scheme(str(raw_url).strip())
            if cleaned in {":memory:", "memory"}:
                return
            candidate = Path(cleaned)
            store_path = (
                candidate
                if candidate.suffix == ".relate"
                else candidate / f"{database_name}.relate"
            )
        else:
            store_path = Path(cls._dataset_store_path(get_graph_config(), database_name))

        cls._remove_store_path(store_path)

    @staticmethod
    def _row_field(row: DatasetDatabase | Mapping, name: str):
        if isinstance(row, Mapping):
            return row.get(name)
        return getattr(row, name, None)

    @staticmethod
    def _remove_store_path(path: Path) -> None:
        if path.is_dir():
            shutil.rmtree(path, ignore_errors=False)
        elif path.exists():
            path.unlink()

    @staticmethod
    def _dataset_store_path(graph_config, database_name: str) -> str:
        raw_url = _strip_url_scheme((graph_config.graph_database_url or "").strip())
        if not raw_url or raw_url in {":memory:", "memory"}:
            return str(_default_storage_dir() / f"{database_name}.relate")
        configured = Path(raw_url)
        base_dir = configured.parent if configured.suffix == ".relate" else configured
        return str(base_dir / f"{database_name}.relate")

    @classmethod
    def _database_name_for_dataset(cls, dataset_id: UUID | None) -> str:
        if dataset_id is None:
            raise ValueError("dataset_id is required to create a Relate dataset database.")
        database_name = f"{RELATE_DATASET_DATABASE_PREFIX}{UUID(str(dataset_id)).hex}"
        cls._validate_database_name(database_name)
        return database_name

    @classmethod
    def _validate_database_name(cls, database_name: str | None) -> None:
        if not database_name or not database_name.startswith(RELATE_DATASET_DATABASE_PREFIX):
            raise ValueError(
                "Refusing to manage a Relate database that was not created by the "
                f"relate dataset handler: {database_name!r}"
            )
        if not RELATE_DATABASE_NAME_PATTERN.fullmatch(database_name):
            raise ValueError(f"Invalid Relate dataset database name: {database_name!r}")
