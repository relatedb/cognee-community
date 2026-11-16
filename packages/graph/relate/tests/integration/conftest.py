"""Fixtures for embedded Relate integration tests."""

import pathlib
import sys
import uuid
from types import SimpleNamespace

import pytest
from cognee.infrastructure.databases.provenance import make_source_ref_key

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from cognee_community_graph_adapter_relate import RelateAdapter  # noqa: E402
from support import Concept  # noqa: E402


@pytest.fixture
async def adapter(tmp_path):
    """A RelateAdapter backed by a fresh temporary on-disk Relate store."""
    store_path = tmp_path / f"cognee_test_{uuid.uuid4().hex[:12]}.relate"
    instance = RelateAdapter(graph_database_url=str(store_path))
    yield instance
    await instance.close()


@pytest.fixture
async def seeded(adapter):
    """Standard seeded graph: ml -> ai, dl -> ml (is_subset_of), dl -> ai (related_to)."""
    dataset_id, data_id, run_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    key = make_source_ref_key(dataset_id, data_id)
    ai = Concept(name="artificial intelligence", description='the "broad" field')
    ml = Concept(name="machine learning")
    dl = Concept(name="deep learning")
    await adapter.add_nodes([ai, ml, dl], source_ref_key=key, pipeline_run_id=str(run_id))
    await adapter.add_edges(
        [
            (str(ml.id), str(ai.id), "is_subset_of", {"weight": 1}),
            (str(dl.id), str(ml.id), "is_subset_of", {}),
            (str(dl.id), str(ai.id), "related_to", None),
        ],
        source_ref_key=key,
        pipeline_run_id=str(run_id),
    )
    return SimpleNamespace(
        adapter=adapter,
        ai=str(ai.id),
        ml=str(ml.id),
        dl=str(dl.id),
        concepts={"ai": ai, "ml": ml, "dl": dl},
        key=key,
        dataset=str(dataset_id),
        run=str(run_id),
    )
