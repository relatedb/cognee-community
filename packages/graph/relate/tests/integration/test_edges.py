"""Edge CRUD, directionality, deduplication, and batch skip-missing-endpoint tests."""


async def test_has_edge_is_directional_and_label_aware(seeded):
    adapter = seeded.adapter
    assert await adapter.has_edge(seeded.ml, seeded.ai, "is_subset_of")
    assert not await adapter.has_edge(seeded.ai, seeded.ml, "is_subset_of")
    assert not await adapter.has_edge(seeded.ml, seeded.ai, "unrelated_label")


async def test_has_edges_returns_existing_tuples(seeded):
    existing = await seeded.adapter.has_edges(
        [
            (seeded.ml, seeded.ai, "is_subset_of", {}),
            (seeded.ai, seeded.ml, "is_subset_of", {}),
            (seeded.dl, seeded.ai, "related_to", {}),
        ]
    )
    assert existing == [
        (seeded.ml, seeded.ai, "is_subset_of"),
        (seeded.dl, seeded.ai, "related_to"),
    ]
    assert await seeded.adapter.has_edges([]) == []


async def test_edge_upsert_does_not_duplicate(seeded):
    adapter = seeded.adapter
    await adapter.add_edge(seeded.ml, seeded.ai, "is_subset_of", {"weight": 2})
    edges = await adapter.get_edges(seeded.ai)
    assert len(edges) == 2


async def test_get_edges_is_anchor_first(seeded):
    edges = await seeded.adapter.get_edges(seeded.ml)
    triples = {(first, second, rel["relationship_name"]) for first, second, rel in edges}
    assert triples == {
        (seeded.ml, seeded.ai, "is_subset_of"),
        (seeded.ml, seeded.dl, "is_subset_of"),
    }


async def test_add_edges_skips_missing_endpoints(seeded):
    adapter = seeded.adapter
    await adapter.add_edges([(seeded.ml, "missing-node", "dangling", {})])
    assert await adapter.has_edges([(seeded.ml, "missing-node", "dangling", {})]) == []


async def test_edge_identity_survives_separator_characters_in_ids(adapter):
    for node_id in ("a|b", "c", "a", "b|c"):
        await adapter.add_node(node_id, {"name": node_id})
    await adapter.add_edge("a|b", "c", "r")
    await adapter.add_edge("a", "b|c", "r")
    assert await adapter.has_edge("a|b", "c", "r")
    assert await adapter.has_edge("a", "b|c", "r")
    assert not await adapter.has_edge("a", "c", "r")
    _, edges = await adapter.get_graph_data()
    assert len(edges) == 2
