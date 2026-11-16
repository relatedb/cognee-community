"""Register the embedded Relate graph adapter and per-dataset database handler."""

from cognee.infrastructure.databases.dataset_database_handler import (
    use_dataset_database_handler,
)
from cognee.infrastructure.databases.graph import use_graph_adapter

from .relate_adapter import RelateAdapter
from .RelateDatasetDatabaseHandler import RelateDatasetDatabaseHandler


def register() -> None:
    """Register the ``relate`` graph provider and its ``relate`` dataset handler."""
    use_graph_adapter("relate", RelateAdapter)
    use_dataset_database_handler("relate", RelateDatasetDatabaseHandler, "relate")


register()
