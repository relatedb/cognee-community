"""Store persistence, writer lock release, read-gate, factory, and dataset handler tests."""

import shutil
import uuid
from pathlib import Path
from types import MappingProxyType

import cognee
import pytest
from cognee.modules.users.models import DatasetDatabase
from cognee_community_graph_adapter_relate import (
    RelateAdapter,
    RelateDatasetDatabaseHandler,
    register,
)
from support import Concept


def _row(info: dict) -> DatasetDatabase:
    row = DatasetDatabase()
    for key, value in info.items():
        setattr(row, key, value)
    return row


async def test_reads_never_create_missing_or_dropped_store(tmp_path):
    store_path = tmp_path / "missing.relate"
    instance = RelateAdapter(graph_database_url=str(store_path))
    try:
        assert await instance.is_empty() is True
        assert await instance.get_graph_data() == ([], [])
        assert await instance.get_node("anything") is None
        assert await instance.query("MATCH (n) RETURN count(n) AS c") == []
        assert not store_path.exists()

        await instance.add_nodes([Concept(name="created-on-write")])
        assert store_path.exists()
        await instance.close()

        shutil.rmtree(store_path)
        assert not store_path.exists()

        assert await instance.is_empty() is True
        assert await instance.get_graph_data() == ([], [])
        assert await instance.get_node("anything") is None
        assert not store_path.exists()

        await instance.add_nodes([Concept(name="recreated-on-write")])
        assert store_path.exists()
    finally:
        await instance.close()


async def test_file_persistence_reopen_and_writer_lock_release(tmp_path):
    store_path = tmp_path / "durable.relate"
    first = RelateAdapter(graph_database_url=str(store_path))
    concept = Concept(name="persisted")
    try:
        await first.add_nodes([concept])
        assert not await first.is_empty()

        competing = RelateAdapter(graph_database_url=str(store_path))
        with pytest.raises(Exception, match="lock|writer|OperationalError"):
            await competing.add_nodes([Concept(name="blocked")])
        await competing.close()
    finally:
        await first.close()

    reopened = RelateAdapter(graph_database_url=str(store_path))
    try:
        loaded = await reopened.get_node(str(concept.id))
        assert loaded is not None
        assert loaded["name"] == "persisted"
        await reopened.add_nodes([Concept(name="second-session")])
        nodes, _ = await reopened.get_graph_data()
        assert len(nodes) == 2
    finally:
        await reopened.close()


async def test_dataset_handler_create_isolate_and_delete(tmp_path, monkeypatch):
    from cognee.infrastructure.databases.graph.config import get_graph_config

    register()
    cognee.config.set_graph_database_provider("relate")
    cognee.config.set_graph_db_config({"graph_database_url": str(tmp_path)})
    monkeypatch.setattr(get_graph_config(), "graph_database_provider", "relate")
    monkeypatch.setattr(get_graph_config(), "graph_database_url", str(tmp_path))

    ds_a = uuid.uuid4()
    ds_b = uuid.uuid4()
    info_a = await RelateDatasetDatabaseHandler.create_dataset(ds_a, None)
    info_b = await RelateDatasetDatabaseHandler.create_dataset(ds_b, None)

    assert info_a["graph_database_provider"] == "relate"
    assert info_a["graph_dataset_database_handler"] == "relate"
    assert info_a["graph_database_name"] == f"cognee_{ds_a.hex}"
    assert Path(info_a["graph_database_url"]).exists()

    resolved = await RelateDatasetDatabaseHandler.resolve_dataset_connection_info(_row(info_a))
    assert resolved.graph_database_connection_info == {}

    a = RelateAdapter(
        graph_database_url=info_a["graph_database_url"],
        database_name=info_a["graph_database_name"],
    )
    b = RelateAdapter(
        graph_database_url=info_b["graph_database_url"],
        database_name=info_b["graph_database_name"],
    )
    try:
        node = Concept(name="only-in-a")
        await a.add_nodes([node])
        assert await a.has_node(str(node.id))
        assert not await b.has_node(str(node.id))
        assert await b.is_empty()
    finally:
        await a.close()
        await b.close()

    await RelateDatasetDatabaseHandler.delete_dataset(_row(info_a))
    await RelateDatasetDatabaseHandler.delete_dataset(MappingProxyType(info_b))
    assert not Path(info_a["graph_database_url"]).exists()
    assert not Path(info_b["graph_database_url"]).exists()


async def test_dataset_handler_refuses_foreign_and_wrong_provider(tmp_path, monkeypatch):
    from cognee.infrastructure.databases.graph.config import get_graph_config

    register()
    with pytest.raises(ValueError):
        await RelateDatasetDatabaseHandler.delete_dataset(
            _row({"graph_database_name": "cognee", "graph_database_url": str(tmp_path)})
        )

    monkeypatch.setattr(get_graph_config(), "graph_database_provider", "networkx")
    with pytest.raises(ValueError):
        await RelateDatasetDatabaseHandler.create_dataset(uuid.uuid4(), None)


async def test_cognee_factory_constructs_registered_adapter(tmp_path):
    from cognee.infrastructure.databases.graph import get_graph_engine
    from cognee.infrastructure.databases.graph.get_graph_engine import graph_engine_cache

    register()
    db_dir = tmp_path / "factory"
    cognee.config.set_graph_database_provider("relate")
    cognee.config.set_graph_db_config(
        {
            "graph_database_url": str(db_dir),
            "graph_database_name": "factory_test",
            "graph_dataset_database_handler": "relate",
        }
    )

    try:
        engine = await get_graph_engine()
        assert isinstance(engine, RelateAdapter)
        await engine.add_nodes([Concept(name="via-factory")])
        nodes, _ = await engine.get_graph_data()
        assert len(nodes) == 1 and nodes[0][1]["name"] == "via-factory"
    finally:
        await graph_engine_cache.aevict_for_database("factory_test")
