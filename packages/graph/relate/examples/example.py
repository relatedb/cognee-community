"""Example usage of the embedded Relate graph adapter for Cognee."""

import asyncio
import os
import pathlib

os.environ.setdefault("GRAPH_DATASET_DATABASE_HANDLER", "relate")

import cognee
from cognee_community_graph_adapter_relate import register


async def main() -> None:
    register()
    cognee.config.set_graph_database_provider("relate")

    base_path = pathlib.Path(__file__).parent
    cognee.config.system_root_directory(str(base_path / ".cognee_system"))
    cognee.config.data_root_directory(str(base_path / ".data_storage"))
    cognee.config.set_graph_db_config(
        {
            "graph_database_url": str(base_path / ".relate_data"),
            "graph_database_name": "relate_example",
            "graph_dataset_database_handler": "relate",
        }
    )

    sample_data = [
        "Relate is an embedded graph database with native Cypher.",
        "Knowledge graphs represent entities and the relationships between them.",
        "Cognee combines knowledge graphs with vector search to build AI memory.",
    ]

    await cognee.prune.prune_data()
    await cognee.prune.prune_system(metadata=True)

    await cognee.add(sample_data, "relate_knowledge")
    await cognee.cognify(["relate_knowledge"])

    results = await cognee.search(
        query_type=cognee.SearchType.GRAPH_COMPLETION,
        query_text="What is Relate?",
    )
    for index, result in enumerate(results, 1):
        print(f"{index}. {result}")


if __name__ == "__main__":
    asyncio.run(main())
