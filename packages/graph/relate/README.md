# Cognee Community Graph Adapter - Relate

This package provides a native embedded [Relate](https://github.com/relatedb/relate) graph database adapter for the Cognee framework, without requiring an external Neo4j or separate graph server process.

## Installation

```bash
pip install cognee-community-graph-adapter-relate
```

Or locally from this directory:

```bash
uv sync --all-extras
# OR
poetry install
```

## Usage

```python
import asyncio

import cognee
from cognee.infrastructure.databases.graph import get_graph_engine
from cognee_community_graph_adapter_relate import register


async def main():
    register()

    cognee.config.set_graph_database_provider("relate")
    cognee.config.set_graph_db_config(
        {
            # Directory (resolves <dir>/<database_name>.relate), explicit .relate path, or ":memory:"
            "graph_database_url": ".relate_stores",
            "graph_database_name": "my_graph",
            "graph_dataset_database_handler": "relate",
        }
    )

    await cognee.add(["Relate is an embedded graph database with native Cypher."], "my_dataset")
    await cognee.cognify(["my_dataset"])
    results = await cognee.search(
        query_type=cognee.SearchType.GRAPH_COMPLETION,
        query_text="What is Relate?",
    )

    graph_engine = await get_graph_engine()
    nodes, edges = await graph_engine.get_graph_data()
    print(f"Nodes: {len(nodes)}, Edges: {len(edges)}, Results: {len(results)}")


if __name__ == "__main__":
    asyncio.run(main())
```

## Configuration

| Key | Default | Description |
|-----|---------|-------------|
| `graph_database_url` | `$RELATE_STORAGE_PATH` or `<system_root_directory>/databases/relate` | `":memory:"`, a `.relate` store path, or a directory under which `<database_name>.relate` is created |
| `graph_database_name` | `cognee` | Store filename stem (or per-dataset database name `cognee_<uuid>` under access control) |
| `graph_dataset_database_handler` | – | Set to `"relate"` (or `GRAPH_DATASET_DATABASE_HANDLER=relate`) for one embedded `.relate` store per dataset |

## Design & Operational Notes

- **Native Relate Cypher**: Uses native Relate Cypher directly rather than Neo4j/APOC emulation (list comprehensions for `belongs_to_set`, `SET n:$(label)`, and `MERGE (a)-[r:$(rel)]->(b)`).
- **Embedded lifecycle**: Each `RelateAdapter` owns one `RelateStore` and its dedicated worker thread. Persistent stores enforce an exclusive single-writer lease (`close()` releases the lock). This backend targets single-process local, CLI, test, and embedded agent workloads rather than multi-process concurrent writers.
- **Full `GraphDBInterface` & provenance coverage**: Implements node/edge CRUD, traversal, subgraph/neighborhood queries, analytics metrics, feedback weights, node truth state, triplet batching, and Cognee's 15-method graph-native provenance contract.

## Running tests

```bash
uv run pytest tests/unit -q         # Offline conformance & AST-parity tests
uv run pytest tests/integration -q  # Embedded relate-db integration tests (no server/secrets needed)
```

## License

This project is licensed under the Apache-2.0 License (matching `cognee-community`).
