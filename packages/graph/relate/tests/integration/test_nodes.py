"""Node CRUD, upsert, belongs_to_set union, timestamp, and cascade-delete tests."""

import asyncio
from uuid import UUID, uuid4

import pytest
from cognee.infrastructure.databases.provenance import (
    EdgeIdentity,
    make_source_ref_key,
    make_source_run_ref,
)
from support import Concept


async def test_empty_database(adapter):
    assert await adapter.is_empty()
    assert not await adapter.has_node("no-such-node")
    assert await adapter.get_nodes([]) == []
    assert await adapter.get_node("no-such-node") is None


async def test_add_and_get_nodes(adapter):
    ai = Concept(name="artificial intelligence", description='the "broad" field')
    ml = Concept(name="machine learning")
    await adapter.add_nodes([ai, ml])

    assert not await adapter.is_empty()
    assert await adapter.has_node(str(ai.id))

    node = await adapter.get_node(str(ai.id))
    assert node["id"] == str(ai.id)
    assert node["name"] == "artificial intelligence"
    assert node["description"] == 'the "broad" field'
    assert node["metadata"] == {"index_fields": ["name"]}

    nodes = await adapter.get_nodes([str(ai.id), str(ml.id)])
    assert {n["name"] for n in nodes} == {"artificial intelligence", "machine learning"}


async def test_add_nodes_upserts_without_duplicating(adapter):
    ml = Concept(name="machine learning")
    await adapter.add_nodes([ml])
    await adapter.add_nodes([Concept(id=ml.id, name="machine learning", description="updated")])

    nodes = await adapter.get_nodes([str(ml.id)])
    assert len(nodes) == 1
    assert nodes[0]["description"] == "updated"


async def test_add_node_from_id_and_properties(adapter):
    await adapter.add_node("plain-id", {"name": "plain", "kind": "manual"})
    node = await adapter.get_node("plain-id")
    assert node["id"] == "plain-id"
    assert node["kind"] == "manual"


async def test_add_nodes_with_duplicate_ids_and_belongs_to_set_union(adapter):
    first = Concept(name="shared", belongs_to_set=["dataset-a"])
    second = Concept(id=first.id, name="shared", belongs_to_set=["dataset-b"])
    await adapter.add_nodes([first, second])

    node = await adapter.get_node(str(first.id))
    assert set(node["belongs_to_set"]) == {"dataset-a", "dataset-b"}

    third = Concept(id=first.id, name="shared", belongs_to_set=["dataset-c"])
    await adapter.add_nodes([third])
    updated = await adapter.get_node(str(first.id))
    assert set(updated["belongs_to_set"]) == {"dataset-a", "dataset-b", "dataset-c"}


async def test_provenance_stamps_accumulate_and_survive_unstamped_upserts(seeded):
    adapter = seeded.adapter
    ml = seeded.concepts["ml"]

    async def stamps():
        rows = await adapter.query(
            "MATCH (n:`__Node__` {id: $id}) RETURN coalesce(n.source_run_refs, []) AS refs",
            {"id": seeded.ml},
        )
        return set(rows[0]["refs"])

    first = make_source_run_ref(UUID(seeded.run), seeded.key)
    assert await stamps() == {first}

    await adapter.add_nodes([Concept(id=ml.id, name="machine learning")])
    assert await stamps() == {first}

    other_key, other_run = make_source_ref_key(uuid4(), uuid4()), uuid4()
    await adapter.add_nodes(
        [Concept(id=ml.id, name="machine learning")],
        source_ref_key=other_key,
        pipeline_run_id=str(other_run),
    )
    assert await stamps() == {first, make_source_run_ref(other_run, other_key)}


async def test_add_nodes_rejects_malformed_source_ref_key(adapter):
    with pytest.raises(ValueError):
        await adapter.add_nodes([Concept(name="x")], source_ref_key="ds:test")


async def test_created_at_mirrors_payload_and_updated_at_moves(adapter):
    node = Concept(name="timestamps")

    async def stamps():
        rows = await adapter.query(
            "MATCH (n:`__Node__` {id: $id}) RETURN n.created_at AS c, n.updated_at AS u",
            {"id": str(node.id)},
        )
        assert len(rows) == 1
        return rows[0]["c"], rows[0]["u"]

    await adapter.add_nodes([node])
    created, updated = await stamps()
    assert created == node.created_at
    assert updated >= created

    await asyncio.sleep(0.01)
    await adapter.add_nodes([node])
    created_after, updated_after = await stamps()
    assert created_after == node.created_at
    assert updated_after > updated

    fresh = Concept(id=node.id, name="timestamps", description="rebuilt")
    await adapter.add_nodes([fresh])
    created_fresh, _ = await stamps()
    assert created_fresh == fresh.created_at


async def test_extract_node_aliases_get_node(seeded):
    node = await seeded.adapter.extract_node(seeded.ai)
    assert node["name"] == "artificial intelligence"
    nodes = await seeded.adapter.extract_nodes([seeded.ml, seeded.dl])
    assert len(nodes) == 2


async def test_update_node_and_chunk_index(adapter):
    chunk = Concept(name="chunk-0", description="keep-me")
    await adapter.add_nodes([chunk])
    cid = str(chunk.id)

    assert await adapter.update_node(cid, {"valid_to": 9999}) is True
    assert await adapter.update_node("missing-id", {"valid_to": 9999}) is False
    stored = await adapter.get_node(cid)
    assert stored["valid_to"] == 9999
    assert stored["description"] == "keep-me"

    await adapter.update_chunk_index({cid: 3})
    stored_after = await adapter.get_node(cid)
    assert stored_after["chunk_index"] == 3
    assert stored_after["valid_to"] == 9999


async def test_delete_node_and_delete_nodes_cascade_to_edges(seeded):
    adapter = seeded.adapter
    await adapter.add_edge(seeded.dl, seeded.dl, "self_loop")

    await adapter.delete_node(seeded.ml)
    assert not await adapter.has_node(seeded.ml)
    assert not await adapter.has_edge(seeded.dl, seeded.ml, "is_subset_of")
    assert await adapter.has_node(seeded.dl)
    assert await adapter.has_edge(seeded.dl, seeded.ai, "related_to")

    await adapter.delete_nodes([seeded.dl, seeded.dl, seeded.ai])
    assert await adapter.is_empty()
    assert await adapter.find_nodes_by_source_ref(seeded.key) == []


async def test_provenance_is_stripped_from_domain_reads(seeded):
    node = await seeded.adapter.get_node(seeded.ai)
    for key in ("source_ref_keys", "source_dataset_ids", "source_run_ids", "source_run_refs"):
        assert key not in node

    edges_triplets = await seeded.adapter.get_triplets_batch(0, 10)
    assert edges_triplets
    for triplet in edges_triplets:
        for key in ("source_ref_keys", "source_dataset_ids", "source_run_ids", "source_run_refs"):
            assert key not in triplet["start_node"]
            assert key not in triplet["relationship_properties"]
            assert key not in triplet["end_node"]

    snap = await seeded.adapter.get_edge_delete_data(
        [EdgeIdentity(seeded.ml, seeded.ai, "is_subset_of")]
    )
    edge_data = snap[EdgeIdentity(seeded.ml, seeded.ai, "is_subset_of")]
    assert edge_data.source_ref_keys == [seeded.key]
