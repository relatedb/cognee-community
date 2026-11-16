"""Offline Cognee conformance and packaging tests. No LLM secrets required."""

import ast
import importlib
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from cognee_community_graph_adapter_relate import (
    RELATE_SESSION_SOURCE_REVISION,
    RelateAdapter,
    RelateDatasetDatabaseHandler,
    _session,
    register,
)
from contract_suite import assert_graph_contract
from contract_suite.graph_contract import assert_registered

EXPECTED_SESSION_EXPORTS = {
    "Column",
    "CoreError",
    "LeaseOwnershipError",
    "Node",
    "Path",
    "QueryResult",
    "ReadOnlyStoreError",
    "Record",
    "Relationship",
    "RelateStore",
    "RelateTransaction",
    "ResultNormalizationError",
    "StoreClosedError",
    "StoreState",
    "Temporal",
    "TransactionOutcomeIndeterminateError",
    "TransactionState",
    "TransactionStateError",
    "UpdateStatistics",
    "Value",
    "Vector",
    "__version__",
}


def test_conforms_to_cognee_graph_contract():
    assert_graph_contract(RelateAdapter)


def test_register_adds_relate_provider():
    register()
    assert_registered("relate", RelateAdapter)


def test_register_module_import_does_not_shadow_the_function():
    register_module = importlib.import_module("cognee_community_graph_adapter_relate.register")
    importlib.reload(register_module)
    assert_registered("relate", RelateAdapter)
    from cognee_community_graph_adapter_relate import register as exported

    assert callable(exported)


def test_register_adds_relate_dataset_database_handler():
    from cognee.infrastructure.databases.dataset_database_handler import (
        supported_dataset_database_handlers,
    )

    register()
    entry = supported_dataset_database_handlers["relate"]
    assert entry["handler_instance"] is RelateDatasetDatabaseHandler
    assert entry["handler_provider"] == "relate"


def test_dataset_database_name_derivation_and_validation():
    dataset_id = UUID("12345678-1234-5678-1234-567812345678")
    assert (
        RelateDatasetDatabaseHandler._database_name_for_dataset(dataset_id)
        == "cognee_12345678123456781234567812345678"
    )
    with pytest.raises(ValueError):
        RelateDatasetDatabaseHandler._database_name_for_dataset(None)
    for foreign in (
        "cognee",
        "relate",
        "cognee_../x",
        "cognee_" + "a" * 70,
        "",
        "cognee_e2e",
        "cognee_test_abc",
        "cognee_" + "A" * 32,
    ):
        with pytest.raises(ValueError):
            RelateDatasetDatabaseHandler._validate_database_name(foreign)


def test_store_path_resolution(tmp_path, monkeypatch):
    assert RelateAdapter(graph_database_url=":memory:").store_path == ":memory:"
    assert RelateAdapter(graph_database_url="relate://:memory:").store_path == ":memory:"

    explicit_file = tmp_path / "custom.relate"
    assert RelateAdapter(
        graph_database_url=str(explicit_file), database_name="ignored"
    ).store_path == str(explicit_file)

    dir_adapter = RelateAdapter(graph_database_url=str(tmp_path), database_name="tenant_db")
    assert dir_adapter.store_path == str(tmp_path / "tenant_db.relate")

    monkeypatch.setenv("RELATE_STORAGE_PATH", str(tmp_path / "env_root"))
    env_adapter = RelateAdapter(database_name="default_db")
    assert env_adapter.store_path == str(tmp_path / "env_root" / "default_db.relate")


def test_vendored_session_exports_and_revision():
    assert set(_session.__all__) == EXPECTED_SESSION_EXPORTS
    assert RELATE_SESSION_SOURCE_REVISION == "5117e8d"
    assert _session._SOURCE_REVISION == "5117e8d"
    for name in EXPECTED_SESSION_EXPORTS:
        assert hasattr(_session, name)


def test_vendored_session_ast_parity_with_canonical_source():
    canonical_dir = (
        Path(__file__).resolve().parents[6] / "relate-session" / "src" / "relate_session"
    )
    if not canonical_dir.is_dir():
        pytest.skip("canonical sibling relate-session checkout not present")
    vendored_dir = Path(_session.__file__).resolve().parent

    for filename in ("_errors.py", "_results.py", "_store.py", "_transaction.py"):
        canonical_ast = ast.dump(ast.parse((canonical_dir / filename).read_text("utf-8")))
        vendored_ast = ast.dump(ast.parse((vendored_dir / filename).read_text("utf-8")))
        assert vendored_ast == canonical_ast, f"AST drift detected in {filename}"

    canonical_init = ast.parse((canonical_dir / "__init__.py").read_text("utf-8"))
    vendored_init = ast.parse((vendored_dir / "__init__.py").read_text("utf-8"))
    vendored_init.body = [
        node
        for node in vendored_init.body
        if not (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "_SOURCE_REVISION"
                for target in node.targets
            )
        )
    ]
    assert ast.dump(vendored_init) == ast.dump(canonical_init)


async def test_provenance_fold_validates_source_ref_key_offline(tmp_path):
    from cognee.infrastructure.databases.provenance import EdgeIdentity, make_source_ref_key

    store_file = tmp_path / "should_not_exist.relate"
    adapter = RelateAdapter(graph_database_url=str(store_file))
    valid_key = make_source_ref_key(uuid4(), uuid4())

    with pytest.raises(ValueError):
        await adapter.add_nodes([], source_ref_key="ds:invalid", pipeline_run_id=str(uuid4()))
    with pytest.raises(ValueError):
        await adapter.add_nodes([], source_ref_key=valid_key, pipeline_run_id="not-a-uuid")
    with pytest.raises(ValueError):
        await adapter.add_edges([], source_ref_key="ds:invalid", pipeline_run_id=str(uuid4()))
    with pytest.raises(ValueError):
        await adapter.attach_node_source_refs(["n1"], ["ds:invalid"], str(uuid4()))
    with pytest.raises(ValueError):
        await adapter.attach_edge_source_refs(
            [EdgeIdentity("a", "b", "r")], [valid_key], "not-a-uuid"
        )
    assert not store_file.exists()
